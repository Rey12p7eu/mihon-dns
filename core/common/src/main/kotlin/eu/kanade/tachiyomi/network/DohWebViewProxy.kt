package eu.kanade.tachiyomi.network

import android.os.Handler
import android.os.Looper
import androidx.webkit.ProxyConfig
import androidx.webkit.ProxyController
import androidx.webkit.WebViewFeature
import logcat.LogPriority
import okhttp3.Dns
import okhttp3.OkHttpClient
import tachiyomi.core.common.util.system.logcat
import java.io.BufferedInputStream
import java.io.IOException
import java.io.InputStream
import java.io.OutputStream
import java.net.InetAddress
import java.net.InetSocketAddress
import java.net.ServerSocket
import java.net.Socket
import java.net.URI
import java.util.concurrent.Executor
import java.util.concurrent.Executors
import java.util.concurrent.atomic.AtomicBoolean

class DohWebViewProxy(
    private val preferences: NetworkPreferences,
) {
    private data class DohConfig(
        val provider: Int,
        val customUrl: String,
        val customBootstrapIps: String,
    )

    private val mainHandler = Handler(Looper.getMainLooper())
    private val mainExecutor = Executor { runnable -> mainHandler.post(runnable) }
    private val relayExecutor = Executors.newCachedThreadPool { runnable ->
        Thread(runnable, "mihon-doh-webview-proxy").apply { isDaemon = true }
    }

    private val lock = Any()
    private val running = AtomicBoolean(false)
    private var serverSocket: ServerSocket? = null
    private var activeConfig: DohConfig? = null
    private var activeDns: Dns? = null
    private var activePort: Int = -1

    fun sync() {
        val desired = DohConfig(
            provider = preferences.dohProvider.get(),
            customUrl = preferences.customDnsUrl.get().trim(),
            customBootstrapIps = preferences.customDnsBootstrapIps.get().trim(),
        )

        synchronized(lock) {
            if (desired == activeConfig) return

            val dns = buildDohDns(desired)
            if (dns == null) {
                stopLocked()
                activeConfig = desired
                clearProxyOverride()
                return
            }

            activeDns = dns
            activeConfig = desired

            if (!running.get() || serverSocket == null || serverSocket?.isClosed == true) {
                startLocked()
            }

            if (activePort > 0) {
                applyProxyOverride(activePort)
            }
        }
    }

    fun stop() {
        synchronized(lock) {
            stopLocked()
            activeConfig = null
            clearProxyOverride()
        }
    }

    private fun startLocked() {
        try {
            val socket = ServerSocket(0, 64, InetAddress.getByName("127.0.0.1"))
            serverSocket = socket
            activePort = socket.localPort
            running.set(true)

            relayExecutor.execute {
                while (running.get() && !socket.isClosed) {
                    try {
                        val client = socket.accept()
                        relayExecutor.execute { handleClient(client) }
                    } catch (_: IOException) {
                        if (!running.get()) break
                    }
                }
            }
            logcat(LogPriority.INFO) { "DohWebViewProxy started on 127.0.0.1:$activePort" }
        } catch (e: IOException) {
            logcat(LogPriority.ERROR, e) { "Failed to start DohWebViewProxy" }
            running.set(false)
            activePort = -1
        }
    }

    private fun stopLocked() {
        running.set(false)
        activePort = -1
        activeDns = null
        try {
            serverSocket?.close()
        } catch (_: IOException) {
            // Ignore
        }
        serverSocket = null
    }

    private fun applyProxyOverride(port: Int) {
        mainHandler.post {
            if (!WebViewFeature.isFeatureSupported(WebViewFeature.PROXY_OVERRIDE)) {
                logcat(LogPriority.WARN) { "WebView PROXY_OVERRIDE not supported on this device" }
                return@post
            }
            val proxyUrl = "http" + "://127.0.0.1:$port"
            val config = ProxyConfig.Builder()
                .addProxyRule(proxyUrl)
                .addBypassRule("<local>")
                .build()
            try {
                ProxyController.getInstance().setProxyOverride(config, mainExecutor) {
                    logcat(LogPriority.INFO) { "WebView proxy override applied: 127.0.0.1:$port" }
                }
            } catch (e: Exception) {
                logcat(LogPriority.ERROR, e) { "Failed to apply WebView proxy override" }
            }
        }
    }

    private fun clearProxyOverride() {
        mainHandler.post {
            if (!WebViewFeature.isFeatureSupported(WebViewFeature.PROXY_OVERRIDE)) return@post
            try {
                ProxyController.getInstance().clearProxyOverride(mainExecutor) {
                    logcat(LogPriority.INFO) { "WebView proxy override cleared" }
                }
            } catch (e: Exception) {
                logcat(LogPriority.ERROR, e) { "Failed to clear WebView proxy override" }
            }
        }
    }

    private fun handleClient(client: Socket) {
        val dns = synchronized(lock) { activeDns }
        if (dns == null) {
            closeQuietly(client)
            return
        }

        try {
            client.soTimeout = SOCKET_TIMEOUT_MS
            val input = BufferedInputStream(client.getInputStream())
            val output = client.getOutputStream()

            val requestLine = readLine(input) ?: return
            val parts = requestLine.split(" ", limit = 3)
            if (parts.size < 3) return

            val method = parts[0]
            val target = parts[1]
            val version = parts[2]

            val headers = mutableListOf<String>()
            while (true) {
                val line = readLine(input) ?: break
                if (line.isEmpty()) break
                headers.add(line)
            }

            if (method.equals("CONNECT", ignoreCase = true)) {
                handleConnect(client, input, output, target, dns)
            } else {
                handleHttp(client, input, output, method, target, version, headers, dns)
            }
        } catch (_: Exception) {
            // Ignore
        } finally {
            closeQuietly(client)
        }
    }

    private fun handleConnect(
        client: Socket,
        clientIn: InputStream,
        clientOut: OutputStream,
        target: String,
        dns: Dns,
    ) {
        val (host, port) = parseHostPort(target, 443)
        val upstream = connectViaDoh(host, port, dns) ?: run {
            writeSimpleResponse(clientOut, 502, "Bad Gateway")
            return
        }

        try {
            upstream.soTimeout = SOCKET_TIMEOUT_MS
            val established = "HTTP/1.1 200 Connection Established\r\n\r\n"
            clientOut.write(established.toByteArray(Charsets.ISO_8859_1))
            clientOut.flush()
            relayBidirectional(client, clientIn, clientOut, upstream)
        } finally {
            closeQuietly(upstream)
        }
    }

    private fun handleHttp(
        client: Socket,
        clientIn: InputStream,
        clientOut: OutputStream,
        method: String,
        target: String,
        version: String,
        headers: List<String>,
        dns: Dns,
    ) {
        val uri = try {
            URI(target)
        } catch (_: Exception) {
            writeSimpleResponse(clientOut, 400, "Bad Request")
            return
        }

        val host = uri.host ?: headers
            .firstOrNull { it.startsWith("Host:", ignoreCase = true) }
            ?.substringAfter(":")
            ?.trim()
            ?.substringBefore(":")
            ?: run {
                writeSimpleResponse(clientOut, 400, "Bad Request")
                return
            }

        val port = if (uri.port != -1) uri.port else 80
        val path = buildString {
            append(if (uri.rawPath.isNullOrEmpty()) "/" else uri.rawPath)
            if (!uri.rawQuery.isNullOrEmpty()) {
                append('?')
                append(uri.rawQuery)
            }
        }

        val upstream = connectViaDoh(host, port, dns) ?: run {
            writeSimpleResponse(clientOut, 502, "Bad Gateway")
            return
        }

        try {
            upstream.soTimeout = SOCKET_TIMEOUT_MS
            val upstreamOut = upstream.getOutputStream()

            val sb = StringBuilder()
            sb.append(method).append(' ').append(path).append(' ').append(version).append("\r\n")
            for (header in headers) {
                val lower = header.lowercase()
                if (
                    lower.startsWith("proxy-connection:") ||
                    lower.startsWith("proxy-authorization:") ||
                    lower.startsWith("connection:")
                ) {
                    continue
                }
                sb.append(header).append("\r\n")
            }
            sb.append("Connection: close\r\n\r\n")

            upstreamOut.write(sb.toString().toByteArray(Charsets.ISO_8859_1))
            upstreamOut.flush()
            relayBidirectional(client, clientIn, clientOut, upstream)
        } finally {
            closeQuietly(upstream)
        }
    }

    private fun connectViaDoh(host: String, port: Int, dns: Dns): Socket? {
        val addresses = try {
            dns.lookup(host)
        } catch (e: Exception) {
            logcat(LogPriority.WARN, e) { "DoH lookup failed for $host" }
            return null
        }
        if (addresses.isEmpty()) {
            return null
        }
        for (address in addresses) {
            val socket = Socket()
            try {
                socket.connect(InetSocketAddress(address, port), CONNECT_TIMEOUT_MS)
                return socket
            } catch (_: IOException) {
                closeQuietly(socket)
            }
        }
        return null
    }

    private fun relayBidirectional(
        client: Socket,
        clientIn: InputStream,
        clientOut: OutputStream,
        upstream: Socket,
    ) {
        val upstreamIn = upstream.getInputStream()
        val upstreamOut = upstream.getOutputStream()

        val future = relayExecutor.submit {
            copyStream(clientIn, upstreamOut)
            try {
                upstream.shutdownOutput()
            } catch (_: IOException) {
                // Ignore
            }
        }

        copyStream(upstreamIn, clientOut)
        try {
            client.shutdownOutput()
        } catch (_: IOException) {
            // Ignore
        }
        try {
            future.get()
        } catch (_: Exception) {
            // Ignore
        }
    }

    private fun copyStream(input: InputStream, output: OutputStream) {
        val buffer = ByteArray(16 * 1024)
        try {
            while (true) {
                val read = input.read(buffer)
                if (read == -1) break
                output.write(buffer, 0, read)
                output.flush()
            }
        } catch (_: IOException) {
            // Ignore
        }
    }

    private fun readLine(input: InputStream): String? {
        val sb = StringBuilder()
        var prev = -1
        while (true) {
            val b = input.read()
            if (b == -1) {
                return if (sb.isEmpty()) null else sb.toString()
            }
            if (b == '\n'.code) {
                if (prev == '\r'.code && sb.isNotEmpty()) {
                    sb.deleteCharAt(sb.length - 1)
                }
                return sb.toString()
            }
            sb.append(b.toChar())
            prev = b
        }
    }

    private fun parseHostPort(target: String, defaultPort: Int): Pair<String, Int> {
        return if (target.startsWith("[")) {
            val closing = target.indexOf(']')
            val host = if (closing != -1) target.substring(1, closing) else target
            val portPart = if (closing != -1 && closing + 2 <= target.length && target[closing + 1] == ':') {
                target.substring(closing + 2).toIntOrNull()
            } else {
                null
            }
            host to (portPart ?: defaultPort)
        } else {
            val lastColon = target.lastIndexOf(':')
            if (lastColon != -1) {
                val parsedPort = target.substring(lastColon + 1).toIntOrNull() ?: defaultPort
                target.substring(0, lastColon) to parsedPort
            } else {
                target to defaultPort
            }
        }
    }

    private fun writeSimpleResponse(output: OutputStream, code: Int, message: String) {
        try {
            val response = "HTTP/1.1 $code $message\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
            output.write(response.toByteArray(Charsets.ISO_8859_1))
            output.flush()
        } catch (_: IOException) {
            // Ignore
        }
    }

    private fun closeQuietly(socket: Socket?) {
        try {
            socket?.close()
        } catch (_: IOException) {
            // Ignore
        }
    }

    private fun buildDohDns(config: DohConfig): Dns? {
        if (config.provider == PREF_DNS_NONE) return null
        val builder = OkHttpClient.Builder()
        when (config.provider) {
            PREF_DNS_GOOGLE -> builder.dohGoogle()
            PREF_DNS_CLOUDFLARE -> builder.dohCloudflare()
            PREF_DNS_ADGUARD -> builder.dohAdGuard()
            PREF_DNS_DNSWATCH -> builder.dohDNSWatch()
            PREF_DNS_QUAD9 -> builder.dohQuad9()
            PREF_DNS_DNSSB -> builder.dohDnsSb()
            PREF_DNS_CANADIAN_SHIELD -> builder.dohCanadianShield()
            PREF_DNS_TIAR -> builder.dohTiar()
            PREF_DNS_CUSTOM -> {
                val bootstrapIps = config.customBootstrapIps
                    .split(",")
                    .map { it.trim() }
                    .filter { it.isNotEmpty() }
                if (!builder.addCustomDns(config.customUrl, bootstrapIps)) {
                    return null
                }
            }
            PREF_DNS_ADGUARD_DNS -> builder.dohAdGuardDnsCom()
            PREF_DNS_CENSURFRIDNS_ANYCAST -> builder.dohCensurfridnsAnycast()
            PREF_DNS_CENSURFRIDNS_UNICAST -> builder.dohCensurfridnsUnicast()
            PREF_DNS_CONTROLD_HAGEZI_PRO -> builder.dohControlDHageziPro()
            PREF_DNS_CONTROLD_P2 -> builder.dohControlDP2()
            PREF_DNS_MULLVAD -> builder.dohMullvad()
            PREF_DNS_MULLVAD_ADBLOCK -> builder.dohMullvadAdblock()
            PREF_DNS_MULLVAD_BASE -> builder.dohMullvadBase()
            PREF_DNS_MULLVAD_EXTENDED -> builder.dohMullvadExtended()
            PREF_DNS_MULLVAD_FAMILY -> builder.dohMullvadFamily()
            PREF_DNS_MULLVAD_ALL -> builder.dohMullvadAll()
            PREF_DNS_ZFYSORA -> builder.dohZfysora()
            PREF_DNS_ANTIIKLAN -> builder.dohAntiIklan()
            else -> return null
        }
        val dns = builder.build().dns
        return if (dns === Dns.SYSTEM) null else dns
    }

    private companion object {
        private const val CONNECT_TIMEOUT_MS = 15_000
        private const val SOCKET_TIMEOUT_MS = 60_000
    }
}
