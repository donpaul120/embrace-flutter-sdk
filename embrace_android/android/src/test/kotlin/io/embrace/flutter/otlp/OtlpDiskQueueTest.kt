package io.embrace.flutter.otlp

import io.embrace.flutter.otlp.OtlpDiskQueue.SendResult
import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertTrue
import org.junit.Rule
import org.junit.Test
import org.junit.rules.TemporaryFolder
import java.io.File

class OtlpDiskQueueTest {

    @get:Rule
    val temp = TemporaryFolder()

    private var now = 1_000_000L

    private fun queue(
        dir: File = File(temp.root, "q"),
        maxBytes: Long = OtlpDiskQueue.DEFAULT_MAX_BYTES,
        maxAgeMs: Long = OtlpDiskQueue.DEFAULT_MAX_AGE_MS,
    ) = OtlpDiskQueue(dir, maxBytes, maxAgeMs) { now }

    private fun body(text: String) = text.toByteArray()

    private fun drainAll(queue: OtlpDiskQueue): List<String> {
        val sent = mutableListOf<String>()
        queue.drain { sent += String(it); SendResult.DELIVERED }
        return sent
    }

    @Test
    fun `drain sends saved bodies oldest first and deletes them`() {
        val q = queue()
        q.store(body("a")); now++
        q.store(body("b"))
        q.store(body("c")) // same millisecond as b: the sequence keeps the order

        assertEquals(listOf("a", "b", "c"), drainAll(q))
        assertEquals(0, q.size())
    }

    @Test
    fun `a clock set back still sorts new bodies after the saved ones`() {
        val q = queue(maxBytes = 1)
        q.store(body("a"))
        now -= 60_000
        q.store(body("b")) // over the size limit: the oldest, a, is the one trimmed

        assertEquals(listOf("b"), drainAll(q))
    }

    @Test
    fun `after a relaunch with the clock set back, new bodies still sort last`() {
        val dir = File(temp.root, "relaunch")
        queue(dir).apply { store(body("a")); store(body("b")) }
        now -= 60_000

        queue(dir, maxBytes = 2).store(body("c")) // a new process: its sequence starts again

        assertEquals(listOf("b", "c"), drainAll(queue(dir)))
    }

    @Test
    fun `retry stops the drain and keeps that body and the rest`() {
        val q = queue()
        listOf("a", "b", "c").forEach { q.store(body(it)); now++ }

        val sent = mutableListOf<String>()
        val delivered = q.drain {
            sent += String(it)
            if (String(it) == "b") SendResult.RETRY else SendResult.DELIVERED
        }

        assertEquals(1, delivered)
        assertEquals(listOf("a", "b"), sent)
        assertEquals(listOf("b", "c"), drainAll(q))
    }

    @Test
    fun `rejected bodies are dropped and the drain goes on`() {
        val q = queue()
        listOf("a", "b", "c").forEach { q.store(body(it)); now++ }

        val delivered = q.drain {
            if (String(it) == "a") SendResult.REJECTED else SendResult.DELIVERED
        }

        assertEquals(2, delivered)
        assertEquals(0, q.size())
    }

    @Test
    fun `bodies survive a new process`() {
        val dir = File(temp.root, "q")
        queue(dir).store(body("before restart"))

        assertEquals(listOf("before restart"), drainAll(queue(dir)))
    }

    @Test
    fun `bodies older than the max age are dropped`() {
        val q = queue(maxAgeMs = 1_000)
        q.store(body("old"))
        now += 600
        q.store(body("newer"))
        now += 600 // "old" is now 1200 ms old

        assertEquals(listOf("newer"), drainAll(q))
    }

    @Test
    fun `past the size limit the oldest bodies are dropped first`() {
        val q = queue(maxBytes = 10)
        q.store(body("aaaa")); now++
        q.store(body("bbbb")); now++
        q.store(body("cccc")) // 12 bytes > 10: "aaaa" goes

        assertEquals(listOf("bbbb", "cccc"), drainAll(q))
    }

    @Test
    fun `a single body over the limit is not kept`() {
        val q = queue(maxBytes = 3)
        q.store(body("toolarge"))

        assertEquals(0, q.size())
    }

    @Test
    fun `empty bodies are not saved`() {
        val q = queue()
        q.store(ByteArray(0))

        assertEquals(0, q.size())
    }

    @Test
    fun `half-written files and foreign files are ignored, tmp leftovers removed`() {
        val dir = File(temp.root, "q").apply { mkdirs() }
        val leftover = File(dir, "0000001000000-000001.tmp").apply { writeText("partial") }
        File(dir, "notes.txt").writeText("not ours")
        val q = queue(dir)
        q.store(body("real"))

        assertEquals(listOf("real"), drainAll(q))
        assertFalse(leftover.exists())
        assertTrue(File(dir, "notes.txt").exists())
    }

    @Test
    fun `drain on a queue that was never written is a no-op`() {
        assertEquals(0, queue().drain { throw AssertionError("nothing to send") })
    }
}
