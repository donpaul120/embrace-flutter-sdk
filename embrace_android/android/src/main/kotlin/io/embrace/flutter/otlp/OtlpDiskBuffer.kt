package io.embrace.flutter.otlp

import android.content.Context
import android.util.Log
import io.opentelemetry.exporter.internal.marshal.Marshaler
import io.opentelemetry.exporter.internal.otlp.logs.LogsRequestMarshaler
import io.opentelemetry.exporter.internal.otlp.traces.TraceRequestMarshaler
import io.opentelemetry.sdk.common.CompletableResultCode
import io.opentelemetry.sdk.logs.data.LogRecordData
import io.opentelemetry.sdk.logs.export.LogRecordExporter
import io.opentelemetry.sdk.trace.data.SpanData
import io.opentelemetry.sdk.trace.export.SpanExporter
import java.io.ByteArrayOutputStream
import java.io.File
import java.io.IOException
import java.net.HttpURLConnection
import java.net.URL
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.ExecutorService
import java.util.concurrent.Executors
import java.util.concurrent.RejectedExecutionException
import java.util.concurrent.TimeUnit

/**
 * Keeps OTLP batches that couldn't be exported (the device was offline, the collector was down)
 * on disk, and sends them once an export succeeds again.
 *
 * The stock OTLP exporters retry in memory for a few seconds and then drop the batch, so
 * telemetry recorded on a bad connection, an intent outcome included, was lost. Here a failed
 * batch is serialised to the same OTLP/HTTP protobuf body the exporter would have sent and saved
 * in [OtlpDiskQueue], on the thread that completed the export, so a save never waits behind a
 * drain and still happens after [shutdown]. After every successful export, and once at start-up,
 * the saved bodies are posted to the same endpoint, oldest first, on one background thread.
 *
 * Resent batches go out over [HttpURLConnection] with only [endpoint] and [headers]: an exporter
 * configured with its own TLS context, client certificate, compression or proxy isn't matched.
 *
 * Delivery is at least once: a batch the collector received but whose answer was lost is sent
 * again. Bounded per signal by [OtlpDiskQueue]'s size and age limits.
 *
 * Serialises with OpenTelemetry Java's `exporter.internal` marshalers, which aren't a public API:
 * pinned to `opentelemetry-exporter-otlp` 1.62.0 in this plugin's build, and to be re-checked on
 * every upgrade.
 */
internal class OtlpDiskBuffer(
    private val queue: OtlpDiskQueue,
    private val endpoint: String,
    private val headers: Map<String, String>,
    private val timeoutMs: Int = DEFAULT_TIMEOUT_MS,
    private val executor: ExecutorService = Executors.newSingleThreadExecutor { runnable ->
        Thread(runnable, "emb-flutter-otlp-buffer").apply { isDaemon = true }
    },
) {

    init {
        executor.execute(::drain)
    }

    /**
     * Wraps the live export [live]: on success, sends what is waiting on disk; on failure, saves
     * the batch [marshal] produces. Completes once the batch is either exported or saved, so the
     * caller never retries it itself.
     */
    fun export(live: CompletableResultCode, marshal: () -> Marshaler): CompletableResultCode {
        val result = CompletableResultCode()
        live.whenComplete {
            if (live.isSuccess) {
                try {
                    // Queue the drain before completing, so it runs before anything queued after.
                    executor.execute(::drain)
                } catch (e: RejectedExecutionException) {
                    // Shut down: the batch was sent; what is saved waits for the next launch.
                }
            } else {
                try {
                    queue.store(toBytes(marshal()))
                } catch (e: Throwable) {
                    // Reported as done anyway, so the exporter doesn't retry a batch it can't keep.
                    Log.e(TAG, "Couldn't save an OTLP batch for later; it is lost: ${e.message}")
                }
            }
            result.succeed()
        }
        return result
    }

    /** Exporters using this buffer: [create] shares one buffer per folder. */
    private val users = java.util.concurrent.atomic.AtomicInteger(1)

    /** One more exporter uses this buffer; false if it has already shut down. */
    internal fun acquire(): Boolean {
        while (true) {
            val n = users.get()
            if (n <= 0) return false
            if (users.compareAndSet(n, n + 1)) return true
        }
    }

    /** Stops the background thread once the last exporter using this buffer shuts down. */
    fun shutdown() {
        if (users.decrementAndGet() <= 0) executor.shutdown()
    }

    private fun drain() {
        try {
            queue.drain(::post)
        } catch (e: Throwable) {
            Log.w(TAG, "Couldn't send saved OTLP batches: ${e.message}")
        }
    }

    private fun post(body: ByteArray): OtlpDiskQueue.SendResult {
        var connection: HttpURLConnection? = null
        return try {
            connection = (URL(endpoint).openConnection() as HttpURLConnection).apply {
                requestMethod = "POST"
                doOutput = true
                connectTimeout = timeoutMs
                readTimeout = timeoutMs
                setFixedLengthStreamingMode(body.size)
                setRequestProperty("Content-Type", "application/x-protobuf")
                headers.forEach { (key, value) -> setRequestProperty(key, value) }
            }
            connection.outputStream.use { it.write(body) }
            val code = connection.responseCode
            when {
                code in 200..299 -> OtlpDiskQueue.SendResult.DELIVERED
                // Wrong or rotating credentials, or the wrong endpoint: not the body's fault, so
                // keep the whole queue rather than deleting it one 401 at a time.
                code == 401 || code == 403 || code == 404 -> OtlpDiskQueue.SendResult.RETRY
                code == 408 || code == 429 -> OtlpDiskQueue.SendResult.RETRY
                code in 400..499 -> OtlpDiskQueue.SendResult.REJECTED
                else -> OtlpDiskQueue.SendResult.RETRY
            }
        } catch (e: IOException) {
            OtlpDiskQueue.SendResult.RETRY
        } finally {
            connection?.disconnect()
        }
    }

    private fun toBytes(marshaler: Marshaler): ByteArray =
        ByteArrayOutputStream().also { marshaler.writeBinaryTo(it) }.toByteArray()

    companion object {
        private const val TAG = "EmbraceFlutter"
        const val DEFAULT_TIMEOUT_MS = 10_000

        /** The directory for one signal's queue, in storage that isn't backed up. */
        fun dirFor(noBackupDir: File, signal: String): File =
            File(noBackupDir, "embrace_flutter_otlp/$signal")

        /** One live buffer per folder, so two exporters on one endpoint share a queue and a drain. */
        private val live = ConcurrentHashMap<File, OtlpDiskBuffer>()

        /**
         * The buffer for one signal and endpoint, in [context]'s no-backup storage. An exporter
         * wrapped natively and one added from Dart for the same endpoint get the same buffer,
         * which resends with the first one's [headers].
         */
        fun create(
            context: Context,
            signal: String,
            endpoint: String,
            headers: Map<String, String>,
        ): OtlpDiskBuffer {
            val dir = dirFor(context.noBackupFilesDir, "$signal-${endpoint.hashCode().toUInt()}")
            return live.compute(dir) { _, current ->
                if (current != null && current.acquire()) current
                else OtlpDiskBuffer(OtlpDiskQueue(dir), endpoint, headers)
            }!!
        }
    }
}

/**
 * Wraps an app's own OTLP/HTTP exporters so a batch they can't export (the device is offline, the
 * collector is down) waits on disk and is sent later, instead of being dropped. See
 * [OtlpDiskBuffer] for how and its limits.
 *
 * For a host app that registers its exporters natively, before Flutter starts:
 *
 * ```kotlin
 * Embrace.addJavaSpanExporter(
 *     OtlpDiskBuffering.spans(this, OtlpHttpSpanExporter.builder().setEndpoint(url).build(), url)
 * )
 * ```
 *
 * [endpoint] and [headers] must be the ones the wrapped exporter uses: saved batches are posted
 * there directly. The exporters `addSpanExporter` and `addLogRecordExporter` add from Dart are
 * wrapped already.
 */
object OtlpDiskBuffering {

    @JvmStatic
    @JvmOverloads
    fun spans(
        context: Context,
        exporter: SpanExporter,
        endpoint: String,
        headers: Map<String, String> = emptyMap(),
    ): SpanExporter = DiskBufferedSpanExporter(
        exporter,
        OtlpDiskBuffer.create(context.applicationContext, "spans", endpoint, headers),
    )

    @JvmStatic
    @JvmOverloads
    fun logs(
        context: Context,
        exporter: LogRecordExporter,
        endpoint: String,
        headers: Map<String, String> = emptyMap(),
    ): LogRecordExporter = DiskBufferedLogRecordExporter(
        exporter,
        OtlpDiskBuffer.create(context.applicationContext, "logs", endpoint, headers),
    )
}

/** A [SpanExporter] whose failed batches wait on disk (see [OtlpDiskBuffer]). */
internal class DiskBufferedSpanExporter(
    private val delegate: SpanExporter,
    private val buffer: OtlpDiskBuffer,
) : SpanExporter {

    override fun export(spans: Collection<SpanData>): CompletableResultCode {
        val batch = spans.toList()
        return buffer.export(delegate.export(batch)) { TraceRequestMarshaler.create(batch) }
    }

    override fun flush(): CompletableResultCode = delegate.flush()

    override fun shutdown(): CompletableResultCode {
        buffer.shutdown()
        return delegate.shutdown()
    }
}

/** A [LogRecordExporter] whose failed batches wait on disk (see [OtlpDiskBuffer]). */
internal class DiskBufferedLogRecordExporter(
    private val delegate: LogRecordExporter,
    private val buffer: OtlpDiskBuffer,
) : LogRecordExporter {

    override fun export(logs: Collection<LogRecordData>): CompletableResultCode {
        val batch = logs.toList()
        return buffer.export(delegate.export(batch)) { LogsRequestMarshaler.create(batch) }
    }

    override fun flush(): CompletableResultCode = delegate.flush()

    override fun shutdown(): CompletableResultCode {
        buffer.shutdown()
        return delegate.shutdown()
    }
}
