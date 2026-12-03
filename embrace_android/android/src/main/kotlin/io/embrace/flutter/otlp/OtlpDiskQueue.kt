package io.embrace.flutter.otlp

import java.io.File
import java.util.concurrent.atomic.AtomicLong

/**
 * OTLP request bodies that could not be sent, kept on disk until they can be.
 *
 * One file per body, named so that file names sort oldest first. Bounded: past [maxBytes] or
 * [maxAgeMs], the oldest bodies are dropped first. [store] may run on any thread, alongside one
 * thread that drains: stores are serialised, and a drain only reads and deletes whole files, which
 * are never changed once written.
 */
internal class OtlpDiskQueue(
    private val dir: File,
    private val maxBytes: Long = DEFAULT_MAX_BYTES,
    private val maxAgeMs: Long = DEFAULT_MAX_AGE_MS,
    private val nowMs: () -> Long = System::currentTimeMillis,
) {

    /** What happened to one body handed to the sender. */
    enum class SendResult {
        /** Accepted by the collector: delete it. */
        DELIVERED,

        /** Refused for good (400, 413, another 4xx): the body is the problem, so delete it. */
        REJECTED,

        /**
         * Not sent (offline, timeout, 5xx, 401, 403, 404, 408, 429): keep it and stop until the
         * next drain.
         */
        RETRY,
    }

    private val sequence = AtomicLong()

    /** Saves [body] to send later, then trims the queue to its bounds. */
    @Synchronized
    fun store(body: ByteArray) {
        if (body.isEmpty()) return
        dir.mkdirs()
        // After the newest saved body, so a clock set back can't sort new data first and have
        // size trimming drop it. Strictly after: the sequence restarts in every process.
        val now = nowMs()
        val newest = files().lastOrNull()?.let(::createdAtMs) ?: 0L
        val at = if (now > newest) now else newest + 1
        val name = "%013d-%06d".format(at, sequence.incrementAndGet() % 1_000_000)
        val temp = File(dir, "$name.tmp")
        temp.writeBytes(body)
        if (!temp.renameTo(File(dir, "$name$SUFFIX"))) temp.delete()
        trim()
    }

    /**
     * Hands each saved body, oldest first, to [send]. Stops at the first [SendResult.RETRY], so an
     * offline device doesn't walk the whole queue. Returns how many bodies were delivered.
     */
    fun drain(send: (ByteArray) -> SendResult): Int {
        synchronized(this) { trim() }
        var delivered = 0
        for (file in files()) {
            val body = try {
                // Possibly trimmed by a store since the listing.
                if (!file.exists()) continue
                file.readBytes()
            } catch (e: Exception) {
                file.delete()
                continue
            }
            when (send(body)) {
                SendResult.DELIVERED -> {
                    file.delete()
                    delivered++
                }
                SendResult.REJECTED -> file.delete()
                SendResult.RETRY -> return delivered
            }
        }
        return delivered
    }

    /** Number of bodies waiting. */
    fun size(): Int = files().size

    private fun trim() {
        // Leftovers of a write the process didn't finish.
        dir.listFiles { f -> f.name.endsWith(".tmp") }?.forEach { it.delete() }
        val oldestKept = nowMs() - maxAgeMs
        val kept = files().filter { file ->
            val tooOld = createdAtMs(file)?.let { it < oldestKept } ?: true
            if (tooOld) file.delete()
            !tooOld
        }
        var total = kept.sumOf { it.length() }
        for (file in kept) {
            if (total <= maxBytes) break
            total -= file.length()
            file.delete()
        }
    }

    private fun files(): List<File> =
        dir.listFiles { f -> f.isFile && f.name.endsWith(SUFFIX) }?.sortedBy { it.name } ?: emptyList()

    private fun createdAtMs(file: File): Long? = file.name.substringBefore('-').toLongOrNull()

    companion object {
        const val SUFFIX = ".otlp"
        const val DEFAULT_MAX_BYTES: Long = 5L * 1024 * 1024
        const val DEFAULT_MAX_AGE_MS: Long = 3L * 24 * 60 * 60 * 1000
    }
}
