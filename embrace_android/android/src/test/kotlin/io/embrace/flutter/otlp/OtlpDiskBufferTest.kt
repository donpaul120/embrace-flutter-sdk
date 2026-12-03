package io.embrace.flutter.otlp

import io.opentelemetry.api.trace.SpanContext
import io.opentelemetry.api.trace.SpanKind
import io.opentelemetry.api.trace.TraceFlags
import io.opentelemetry.api.trace.TraceState
import io.opentelemetry.exporter.internal.otlp.traces.TraceRequestMarshaler
import io.opentelemetry.exporter.otlp.http.logs.OtlpHttpLogRecordExporter
import io.opentelemetry.exporter.otlp.http.trace.OtlpHttpSpanExporter
import io.opentelemetry.sdk.common.CompletableResultCode
import io.opentelemetry.sdk.testing.logs.TestLogRecordData
import io.opentelemetry.sdk.testing.trace.TestSpanData
import io.opentelemetry.sdk.trace.data.SpanData
import io.opentelemetry.sdk.trace.data.StatusData
import org.junit.After
import org.junit.Assert.assertArrayEquals
import org.junit.Assert.assertEquals
import org.junit.Assert.assertTrue
import org.junit.Before
import org.junit.Rule
import org.junit.Test
import org.junit.rules.TemporaryFolder
import java.io.BufferedInputStream
import java.io.ByteArrayOutputStream
import java.io.File
import java.io.IOException
import java.io.InputStream
import java.net.InetAddress
import java.net.ServerSocket
import java.net.Socket
import java.util.concurrent.CopyOnWriteArrayList
import java.util.concurrent.ExecutorService
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit

class OtlpDiskBufferTest {

    @get:Rule
    val temp = TemporaryFolder()

    /**
     * A stand-in OTLP collector: answers [status] and records every request. Minimal HTTP/1.1 over
     * a socket (fixed-length and chunked bodies), since android.jar has no HTTP server.
     */
    private class Collector {
        class Request(val path: String, val contentType: String?, val auth: String?, val body: ByteArray)

        @Volatile
        var status = 200
        val requests = CopyOnWriteArrayList<Request>()
        private val socket = ServerSocket(0, 50, InetAddress.getByName("127.0.0.1"))
        private val acceptor = Thread {
            while (!socket.isClosed) {
                val client = try {
                    socket.accept()
                } catch (e: IOException) {
                    break
                }
                Thread { serve(client) }.apply { isDaemon = true }.start()
            }
        }.apply { isDaemon = true; start() }

        private fun serve(client: Socket) = client.use {
            val input = BufferedInputStream(it.getInputStream())
            val output = it.getOutputStream()
            while (true) {
                val requestLine = readLine(input) ?: return
                if (requestLine.isEmpty()) continue
                val headers = mutableMapOf<String, String>()
                while (true) {
                    val line = readLine(input) ?: return
                    if (line.isEmpty()) break
                    headers[line.substringBefore(':').trim().lowercase()] = line.substringAfter(':').trim()
                }
                val body = if (headers["transfer-encoding"]?.contains("chunked") == true) {
                    readChunked(input)
                } else {
                    readExactly(input, headers["content-length"]?.toInt() ?: 0)
                }
                requests += Request(
                    requestLine.split(' ')[1],
                    headers["content-type"],
                    headers["authorization"],
                    body,
                )
                output.write("HTTP/1.1 $status X\r\nContent-Length: 0\r\n\r\n".toByteArray())
                output.flush()
            }
        }

        private fun readLine(input: InputStream): String? {
            val line = ByteArrayOutputStream()
            while (true) {
                val b = input.read()
                if (b == -1) return if (line.size() == 0) null else line.toString("ISO-8859-1")
                if (b == '\n'.code) return line.toString("ISO-8859-1").trimEnd('\r')
                line.write(b)
            }
        }

        private fun readExactly(input: InputStream, n: Int): ByteArray {
            val bytes = ByteArray(n)
            var read = 0
            while (read < n) {
                val r = input.read(bytes, read, n - read)
                if (r == -1) throw IOException("body cut short")
                read += r
            }
            return bytes
        }

        private fun readChunked(input: InputStream): ByteArray {
            val body = ByteArrayOutputStream()
            while (true) {
                val size = readLine(input)!!.substringBefore(';').trim().toInt(16)
                if (size == 0) {
                    while (readLine(input)?.isNotEmpty() == true) Unit // trailers
                    return body.toByteArray()
                }
                body.write(readExactly(input, size))
                readLine(input) // CRLF after the chunk
            }
        }

        fun url(path: String) = "http://127.0.0.1:${socket.localPort}$path"
        fun stop() {
            socket.close()
            acceptor.join(1_000)
        }
    }

    private lateinit var collector: Collector
    private lateinit var executor: ExecutorService
    private lateinit var dir: File

    @Before
    fun setUp() {
        collector = Collector()
        executor = Executors.newSingleThreadExecutor()
        dir = File(temp.root, "spans")
    }

    @After
    fun tearDown() {
        executor.shutdownNow()
        collector.stop()
    }

    private val endpoint get() = collector.url("/v1/traces")

    private fun buffer(
        url: String = endpoint,
        headers: Map<String, String> = emptyMap(),
    ) = OtlpDiskBuffer(OtlpDiskQueue(dir), url, headers, timeoutMs = 2_000, executor = executor)

    /** Waits until the buffer's thread has run everything queued so far. */
    private fun idle() {
        executor.submit {}.get(10, TimeUnit.SECONDS)
    }

    private fun span(name: String, id: Int = 1): SpanData = TestSpanData.builder()
        .setName(name)
        .setKind(SpanKind.INTERNAL)
        .setSpanContext(
            SpanContext.create(
                "0af7651916cd43dd8448eb211c80319c",
                "%016x".format(id),
                TraceFlags.getSampled(),
                TraceState.getDefault(),
            ),
        )
        .setStartEpochNanos(1_000_000_000L)
        .setEndEpochNanos(2_000_000_000L)
        .setHasEnded(true)
        .setStatus(StatusData.unset())
        .build()

    private fun marshal(vararg spans: SpanData) = { TraceRequestMarshaler.create(spans.toList()) }

    private fun bytesOf(vararg spans: SpanData): ByteArray =
        ByteArrayOutputStream().also { TraceRequestMarshaler.create(spans.toList()).writeBinaryTo(it) }
            .toByteArray()

    private fun queueSize() = OtlpDiskQueue(dir).size()

    // --- OtlpDiskBuffer --------------------------------------------------------------------------

    @Test
    fun `a failed export is saved to disk and reported as done`() {
        val b = buffer()
        idle()
        val result = b.export(CompletableResultCode.ofFailure(), marshal(span("send-money")))
        idle()

        assertTrue(result.isDone && result.isSuccess)
        assertEquals(1, queueSize())
        assertEquals(0, collector.requests.size)
    }

    @Test
    fun `a successful export sends what was saved, oldest first, as OTLP protobuf`() {
        val b = buffer(headers = mapOf("Authorization" to "Bearer test"))
        b.export(CompletableResultCode.ofFailure(), marshal(span("first", 1)))
        b.export(CompletableResultCode.ofFailure(), marshal(span("second", 2)))
        idle()

        b.export(CompletableResultCode.ofSuccess(), marshal(span("live", 3)))
        idle()

        assertEquals(0, queueSize())
        assertEquals(2, collector.requests.size)
        assertArrayEquals(bytesOf(span("first", 1)), collector.requests[0].body)
        assertArrayEquals(bytesOf(span("second", 2)), collector.requests[1].body)
        collector.requests.forEach {
            assertEquals("/v1/traces", it.path)
            assertEquals("application/x-protobuf", it.contentType)
            assertEquals("Bearer test", it.auth)
        }
    }

    @Test
    fun `saved batches are sent at start-up`() {
        OtlpDiskQueue(dir).store(bytesOf(span("from last launch")))

        buffer()
        idle()

        assertEquals(0, queueSize())
        assertArrayEquals(bytesOf(span("from last launch")), collector.requests.single().body)
    }

    @Test
    fun `server errors, auth and endpoint errors, 408 and 429 keep the batch for later`() {
        for (code in listOf(500, 503, 401, 403, 404, 408, 429)) {
            dir.deleteRecursively()
            collector.status = code
            OtlpDiskQueue(dir).store(bytesOf(span("kept on $code")))

            buffer()
            idle()

            assertEquals("HTTP $code", 1, queueSize())
        }
    }

    @Test
    fun `a 400 or 413 drops the batch, since resending can't help`() {
        for (code in listOf(400, 413)) {
            dir.deleteRecursively()
            collector.status = code
            OtlpDiskQueue(dir).store(bytesOf(span("dropped on $code")))

            buffer()
            idle()

            assertEquals("HTTP $code", 0, queueSize())
        }
    }

    @Test
    fun `a 401 keeps the whole queue, not just the first batch`() {
        collector.status = 401
        OtlpDiskQueue(dir).apply {
            store(bytesOf(span("one", 1)))
            store(bytesOf(span("two", 2)))
        }

        buffer()
        idle()

        assertEquals(2, queueSize())
        assertEquals(1, collector.requests.size)
    }

    @Test
    fun `a failed batch is saved without waiting for the drain thread`() {
        val gate = java.util.concurrent.CountDownLatch(1)
        executor.execute { gate.await() } // a long drain holds the thread
        val b = buffer()

        val result = b.export(CompletableResultCode.ofFailure(), marshal(span("offline")))

        assertTrue(result.isDone && result.isSuccess)
        assertEquals(1, queueSize())
        gate.countDown()
    }

    @Test
    fun `an unreachable collector keeps the batch`() {
        val closedPort = ServerSocket(0).use { it.localPort }
        OtlpDiskQueue(dir).store(bytesOf(span("offline")))

        buffer(url = "http://127.0.0.1:$closedPort/v1/traces")
        idle()

        assertEquals(1, queueSize())
    }

    @Test
    fun `a marshaler that throws still completes the export`() {
        val b = buffer()
        val result = b.export(CompletableResultCode.ofFailure()) { throw IllegalStateException("boom") }
        idle()

        assertTrue(result.isDone && result.isSuccess)
        assertEquals(0, queueSize())
    }

    @Test
    fun `an export after shutdown completes, and a failed one is still saved`() {
        val b = buffer()
        idle()
        b.shutdown()

        assertTrue(b.export(CompletableResultCode.ofFailure(), marshal(span("late"))).isSuccess)
        assertTrue(b.export(CompletableResultCode.ofSuccess(), marshal(span("late"))).isSuccess)
        assertEquals(1, queueSize())
    }

    @Test
    fun `a shared buffer keeps draining until its last exporter shuts down`() {
        val b = buffer()
        assertTrue(b.acquire()) // a second exporter on the same folder
        idle()
        b.export(CompletableResultCode.ofFailure(), marshal(span("saved")))

        b.shutdown() // the first exporter goes away
        b.export(CompletableResultCode.ofSuccess(), marshal(span("live")))
        idle()
        assertEquals(0, queueSize())

        b.shutdown() // the last one
        assertTrue(executor.isShutdown)
        assertTrue(!b.acquire())
    }

    // --- With the real OTLP exporters ------------------------------------------------------------

    @Test
    fun `spans exported while the collector is down arrive once it is back, byte for byte`() {
        val stock = OtlpHttpSpanExporter.builder()
            .setEndpoint(endpoint)
            .setRetryPolicy(null)
            .build()
        val exporter = DiskBufferedSpanExporter(stock, buffer())
        idle()

        // Down: the stock exporter fails, the batch is saved.
        collector.status = 503
        val offline = listOf(span("send-money", 1), span("emb-session", 2))
        assertTrue(exporter.export(offline).join(10, TimeUnit.SECONDS).isSuccess)
        idle()
        val refusedBody = collector.requests.single().body
        assertEquals(1, queueSize())

        // Back: the next live export succeeds, then the saved batch follows.
        collector.status = 200
        collector.requests.clear()
        assertTrue(exporter.export(listOf(span("live", 3))).join(10, TimeUnit.SECONDS).isSuccess)
        idle()

        assertEquals(0, queueSize())
        assertEquals(2, collector.requests.size)
        // The saved body is exactly what the stock exporter tried to send.
        assertArrayEquals(refusedBody, collector.requests[1].body)
        assertTrue(String(collector.requests[1].body, Charsets.ISO_8859_1).contains("send-money"))
        exporter.shutdown()
    }

    @Test
    fun `logs are buffered the same way`() {
        dir = File(temp.root, "logs")
        val stock = OtlpHttpLogRecordExporter.builder()
            .setEndpoint(collector.url("/v1/logs"))
            .setRetryPolicy(null)
            .build()
        val exporter = DiskBufferedLogRecordExporter(stock, buffer(url = collector.url("/v1/logs")))
        idle()
        val log = TestLogRecordData.builder()
            .setTimestamp(1, TimeUnit.SECONDS)
            .setBody("offline log")
            .build()

        collector.status = 503
        assertTrue(exporter.export(listOf(log)).join(10, TimeUnit.SECONDS).isSuccess)
        idle()
        val refusedBody = collector.requests.single().body
        assertEquals(1, queueSize())

        collector.status = 200
        collector.requests.clear()
        assertTrue(exporter.export(listOf(log)).join(10, TimeUnit.SECONDS).isSuccess)
        idle()

        assertEquals(0, queueSize())
        assertEquals("/v1/logs", collector.requests[1].path)
        assertArrayEquals(refusedBody, collector.requests[1].body)
        exporter.shutdown()
    }
}
