import Testing
import Foundation
import CMoQService
@testable import MoQService

/* Deterministic, NO-SOCKET stats-bridge tests: the copy from a fabricated C
 * moq_media_receiver_stats_t into the public value, at every boundary an
 * older library's stamp can end on. */

private func end<Field>(_ field: KeyPath<moq_media_receiver_stats_t, Field>) -> UInt32 {
    UInt32(MemoryLayout<moq_media_receiver_stats_t>.offset(of: field)! + MemoryLayout<Field>.size)
}

/// Distinct values in every C field, with the full stamp.
private func fullStats() -> moq_media_receiver_stats_t {
    var s = moq_media_receiver_stats_t()
    s.struct_size = UInt32(MemoryLayout<moq_media_receiver_stats_t>.size)
    s.objects_received = 0x8000_0000_0000_0001
    s.objects_queued = 2
    s.bytes_queued = 3
    s.objects_dropped = 4
    s.groups_dropped = 5
    s.keyframes_dropped = 6
    s.parse_drops = 7
    s.overflow_events = 8
    s.pause_transitions = 9
    s.paused = true
    s.catalog_drops = 11
    s.catalog_complete = true
    s.gaps_reported = 13
    s.gap_tails_unknown = 14
    s.reorder_refused = 15
    s.tracks_malformed = 16
    s.catalog_revision = 1
    s._reserved_catalog_revision = 0xFFFF_FFFF
    s.objects_decompressed = 18
    s.decompress_failures = 19
    s.decompress_limited = 20
    s.compression_refused = 21
    s.compression_conflicts = 22
    s.compression_ignored = 23
    s.event_timeline_headers_ignored = 24
    s.loc_order_gaps = 25
    s.loc_order_forced = 26
    s.locmaf_objects_rebuilt = 28
    s.locmaf_objects_undecodable = 29
    s.locmaf_objects_expired = 30
    s.locmaf_objects_late = 31
    s.locmaf_groups_evicted = 32
    s.locmaf_resets = .max
    return s
}

/// What `fullStats()` maps to when the stamp reports through `level`: 0 the
/// v0 prefix, 1 through 6 each appended field in turn (catalog_drops ..
/// tracks_malformed), 7 the revision block, 8 the LOCMAF block.
@available(macOS 13.0, iOS 16.0, tvOS 16.0, watchOS 9.0, *)
private func expected(through level: Int) -> MediaReceiver.Statistics {
    // Non-generic, so every literal takes its parameter's type at once.
    func at(_ n: Int, _ value: UInt64) -> UInt64? { level >= n ? value : nil }
    return MediaReceiver.Statistics(
        objectsReceived: 0x8000_0000_0000_0001, objectsQueued: 2, bytesQueued: 3, objectsDropped: 4,
        groupsDropped: 5, keyframesDropped: 6, parseDrops: 7, overflowEvents: 8, pauseTransitions: 9,
        isPaused: true, catalogDrops: at(1, 11), isCatalogComplete: level >= 2 ? true : nil,
        gapsReported: at(3, 13), gapTailsUnknown: at(4, 14), reorderRefused: at(5, 15),
        tracksMalformed: at(6, 16), catalogRevision: level >= 7 ? UInt32(1) : nil,
        objectsDecompressed: at(7, 18), decompressFailures: at(7, 19), decompressLimited: at(7, 20),
        compressionRefused: at(7, 21), compressionConflicts: at(7, 22), compressionIgnored: at(7, 23),
        eventTimelineHeadersIgnored: at(7, 24), locOrderGaps: at(7, 25), locOrderForced: at(7, 26),
        locmafObjectsRebuilt: at(8, 28), locmafObjectsUndecodable: at(8, 29),
        locmafObjectsExpired: at(8, 30), locmafObjectsLate: at(8, 31),
        locmafGroupsEvicted: at(8, 32), locmafResets: at(8, .max))
}

@Suite("Receiver statistics bridge")
struct ReceiverStatisticsBridgeTests {
    @available(macOS 13.0, iOS 16.0, tvOS 16.0, watchOS 9.0, *)
    @Test("A full stamp maps every C field to its own public field, full width")
    func fullStamp() throws {
        let copied = try copyReceiverStatistics(fullStats())
        #expect(copied == expected(through: 8))
        #expect(copied.locmafResets == .max && copied.objectsReceived == 0x8000_0000_0000_0001)
        #expect(end(\.locmaf_resets) == UInt32(MemoryLayout<moq_media_receiver_stats_t>.size),
                "the LOCMAF block ends the struct")
    }

    @available(macOS 13.0, iOS 16.0, tvOS 16.0, watchOS 9.0, *)
    @Test("Each stamp an older library can end on reports exactly the fields it covers, each block whole")
    func truncationBoundaries() throws {
        let rows: [(stamp: UInt32, level: Int, what: String)] = [
            (end(\.paused), 0, "the v0 prefix"),
            (end(\.catalog_drops) - 1, 0, "inside catalog_drops"),
            (end(\.catalog_drops), 1, "through catalog_drops"),
            (end(\.catalog_complete), 2, "through catalog_complete"),
            (end(\.gaps_reported), 3, "through gaps_reported"),
            (end(\.gap_tails_unknown), 4, "through gap_tails_unknown"),
            (end(\.reorder_refused), 5, "through reorder_refused"),
            (end(\.tracks_malformed), 6, "through tracks_malformed"),
            (end(\.catalog_revision), 6, "inside the revision block"),
            (end(\.loc_order_forced) - 1, 6, "one byte short of the revision block"),
            (end(\.loc_order_forced), 7, "through the revision block"),
            (end(\.locmaf_objects_rebuilt), 7, "inside the LOCMAF block"),
            (end(\.locmaf_resets) - 1, 7, "one byte short of the LOCMAF block"),
            (end(\.locmaf_resets), 8, "through the LOCMAF block"),
        ]
        for row in rows {
            var stats = fullStats()
            stats.struct_size = row.stamp
            #expect(try copyReceiverStatistics(stats) == expected(through: row.level),
                    "stamp \(row.stamp): \(row.what)")
        }
    }

    @available(macOS 13.0, iOS 16.0, tvOS 16.0, watchOS 9.0, *)
    @Test("A stamp below the v0 prefix or past the struct is malformed output, refused")
    func malformedStamps() {
        for stamp in [end(\.paused) - 1, UInt32(0), UInt32(MemoryLayout<moq_media_receiver_stats_t>.size) + 1] {
            var stats = fullStats()
            stats.struct_size = stamp
            #expect(throws: MoQServiceError.internalError(Int32(MOQ_ERR_ABI_MISMATCH)),
                    "stamp \(stamp)") { _ = try copyReceiverStatistics(stats) }
        }
    }
}
