package org.openmoq.moq5.jni

import java.io.File
import java.lang.reflect.Modifier
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertTrue

/**
 * The receiver STATS row: one `moq_media_receiver_get_stats` read on the
 * receiver child, every field published exactly once into a fixed scalar
 * block in the struct's order.
 */
internal class ReceiverStatsRowAuthorityTest {
    private companion object {
        const val ROW = "nativeReceiverStats"
        const val DESCRIPTOR = "(JJ[J)I"
        const val EPOCH_WITH_ROW = 14
        const val EPOCH_WITH_LOCMAF_BLOCK = 20
        val abiHeader = File("../jni/moq5_abi.h")
        val keepRules = File("consumer-rules.pro")
        val preflight = File("../tools/check-jni-endpoint-preflight.sh")
    }

    @Test
    fun `the authority table carries the stats row with its descriptor`() {
        assertTrue(Regex("""X\(\s*$ROW\s*,\s*"\Q$DESCRIPTOR\E"\s*\)""").containsMatchIn(abiHeader.readText()), "MOQ5_ABI_METHODS must carry X($ROW, \"$DESCRIPTOR\")")
    }

    @Test
    fun `the bound bytecode carries the row as an instance public final native method`() {
        val m = NativeBridge::class.java.declaredMethods.single { it.name == ROW }
        assertEquals(listOf(java.lang.Long.TYPE, java.lang.Long.TYPE, LongArray::class.java), m.parameterTypes.toList())
        assertEquals(Integer.TYPE, m.returnType)
        assertTrue(Modifier.isPublic(m.modifiers) && Modifier.isFinal(m.modifiers) && Modifier.isNative(m.modifiers) && !Modifier.isStatic(m.modifiers))
    }

    @Test
    fun `the shipped keep rules carry the row`() {
        assertTrue("public final native int $ROW(long, long, long[]);" in keepRules.readLines().map { it.trim() })
    }

    @Test
    fun `the ABI epoch advanced with the table on both sides`() {
        val declared = Regex("""^#define MOQ5_ABI_EPOCH (\d+)$""", RegexOption.MULTILINE).find(abiHeader.readText())?.groupValues?.get(1)?.toInt()
        assertTrue(declared != null && declared >= EPOCH_WITH_ROW, "the authority's epoch is $declared, needs $EPOCH_WITH_ROW or later")
        assertEquals(declared, NativeBridge.ABI_EPOCH, "the Kotlin side's epoch")
    }

    @Test
    fun `the LOCMAF slots moved the epoch past the 27-scalar stats block`() {
        assertEquals(34, ReceiverStatsScalars.COUNT)
        val declared = Regex("""^#define MOQ5_ABI_EPOCH (\d+)$""", RegexOption.MULTILINE).find(abiHeader.readText())?.groupValues?.get(1)?.toInt()
        assertTrue(declared != null && declared >= EPOCH_WITH_LOCMAF_BLOCK, "the authority's epoch is $declared, needs $EPOCH_WITH_LOCMAF_BLOCK or later")
        assertEquals(declared, NativeBridge.ABI_EPOCH, "the Kotlin side's epoch")
    }

    @Test
    fun `the native row writes every field into the slot the Kotlin carrier names, each block under its own stamp test`() {
        val jni = File("../jni/moq5_jni.c").readText()
        val start = jni.indexOf("static jint JNICALL moq5_impl_nativeReceiverStats(")
        assertTrue(start >= 0, "the stats row is defined")
        val body = jni.substring(start, jni.indexOf("\n}\n", start))
        // Each `out[i] = (jlong)st.<field>;` names the C field; the Kotlin slot
        // is that field's name in upper case.
        val written = Regex("""out\[(\d+)\] = \(jlong\)st\.(\w+);""").findAll(body).map { it.groupValues[2] to it.groupValues[1].toInt() }.toList()
        assertEquals(written.map { it.first }.distinct().size, written.size, "each field written once: $written")
        val slots = ReceiverStatsScalars::class.java.declaredFields.filter { Modifier.isStatic(it.modifiers) && it.type == Integer.TYPE }
            .associate { it.name to it.getInt(null) }
        for ((field, slot) in written) {
            assertEquals(slots[field.uppercase()], slot, "st.$field is written into slot $slot")
        }
        val booleans = Regex("""out\[(\d+)\] = st\.(\w+) \? 1 : 0;""").findAll(body).associate { it.groupValues[2].uppercase() to it.groupValues[1].toInt() }
        assertEquals(mapOf("PAUSED" to ReceiverStatsScalars.PAUSED, "CATALOG_COMPLETE" to ReceiverStatsScalars.CATALOG_COMPLETE), booleans)
        fun presence(last: String) =
            Regex("""if \(MOQ5_RX_STATS_COVERS\(st, $last\)\) \{\s*out\[(\d+)\] = 1;""").find(body)?.groupValues?.get(1)?.toInt()
        assertEquals(ReceiverStatsScalars.HAS_REVISION_BLOCK, presence("loc_order_forced"), "the revision block's presence, under the stamp test through loc_order_forced")
        assertEquals(ReceiverStatsScalars.HAS_LOCMAF_BLOCK, presence("locmaf_resets"), "the LOCMAF block's presence, under the stamp test through locmaf_resets")
        val named = slots.keys - setOf("COUNT", "HAS_REVISION_BLOCK", "HAS_LOCMAF_BLOCK", "PAUSED", "CATALOG_COMPLETE")
        assertEquals(named, written.map { it.first.uppercase() }.toSet(), "every counter slot the carrier names is written by the row")
        val positions = slots.filterKeys { it != "COUNT" }.values
        assertEquals((0 until ReceiverStatsScalars.COUNT).toList(), positions.sorted(), "one slot per position, dense up to COUNT")
    }

    @Test
    fun `the preflight names the stats substrate`() {
        assertTrue(Regex("""RX_SET='[^']*\bmoq_media_receiver_get_stats\b[^']*'""").containsMatchIn(preflight.readText()))
    }
}
