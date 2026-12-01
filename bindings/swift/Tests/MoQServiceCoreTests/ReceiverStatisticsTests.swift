import Testing
import Foundation
@testable import MoQServiceCore

@available(macOS 13.0, iOS 16.0, tvOS 16.0, watchOS 9.0, *)
private struct StatisticsRig {
    let endpointBackend: ScriptedEndpointBackend
    let backend: ScriptedReceiverBackend
    let endpoint: MoQEndpoint
    let receiver: MediaReceiver

    init() throws {
        let endpointBackend = ScriptedEndpointBackend()
        self.endpointBackend = endpointBackend
        backend = ScriptedReceiverBackend(latch: { endpointBackend.isLatched })
        endpoint = MoQEndpoint(configuration: .init(url: URL(string: "moqt://relay.test:4443")!),
                               engine: EndpointEngine(backend: endpointBackend))
        receiver = try MediaReceiver.attach(to: endpoint, configuration: .live(namespace: "live/video"),
                                            backend: backend)
    }
}

/// Distinct values in every field, so a swapped or conflated field shows.
@available(macOS 13.0, iOS 16.0, tvOS 16.0, watchOS 9.0, *)
private func everyField() -> MediaReceiver.Statistics {
    MediaReceiver.Statistics(
        objectsReceived: 0x8000_0000_0000_0001, objectsQueued: 2, bytesQueued: 3, objectsDropped: 4,
        groupsDropped: 5, keyframesDropped: 6, parseDrops: 7, overflowEvents: 8, pauseTransitions: 9,
        isPaused: true, catalogDrops: 11, isCatalogComplete: true, gapsReported: 13, gapTailsUnknown: 14,
        reorderRefused: 15, tracksMalformed: 16, catalogRevision: 1, objectsDecompressed: 18,
        decompressFailures: 19, decompressLimited: 20, compressionRefused: 21, compressionConflicts: 22,
        compressionIgnored: 23, eventTimelineHeadersIgnored: 24, locOrderGaps: 25, locOrderForced: 26,
        locmafObjectsRebuilt: 28, locmafObjectsUndecodable: 29, locmafObjectsExpired: 30,
        locmafObjectsLate: 31, locmafGroupsEvicted: 32, locmafResets: .max)
}

@Suite("Receiver statistics")
struct ReceiverStatisticsTests {
    @available(macOS 13.0, iOS 16.0, tvOS 16.0, watchOS 9.0, *)
    @Test("A snapshot is one backend read on the service thread, every field reaching the public value")
    func everyFieldReachesThePublicValue() async throws {
        let rig = try StatisticsRig()
        #expect(rig.backend.snapshot().statisticsCalls == 0, "nothing reads statistics until asked")
        rig.backend.scriptStatistics(.success(everyField()))
        let statistics = try await rig.receiver.statistics()
        #expect(statistics == everyField())
        #expect(statistics.locmafObjectsRebuilt == 28 && statistics.locmafObjectsUndecodable == 29)
        #expect(statistics.locmafObjectsExpired == 30 && statistics.locmafObjectsLate == 31)
        #expect(statistics.locmafGroupsEvicted == 32 && statistics.locmafResets == .max)
        #expect(statistics.catalogRevision == 1 && statistics.locOrderForced == 26)
        #expect(rig.backend.snapshot().statisticsCalls == 1)
        await rig.endpoint.close()
        #expect(rig.backend.snapshot().violations.isEmpty, "read on the service thread, never after detach")
    }

    @available(macOS 13.0, iOS 16.0, tvOS 16.0, watchOS 9.0, *)
    @Test("Blocks the library did not report stay nil, each independently of the other")
    func unreportedBlocksStayNil() async throws {
        let rig = try StatisticsRig()
        let older = MediaReceiver.Statistics(
            objectsReceived: 1, catalogDrops: 0, isCatalogComplete: false, gapsReported: 0,
            gapTailsUnknown: 0, reorderRefused: 0, tracksMalformed: 0, catalogRevision: 1,
            objectsDecompressed: 0, decompressFailures: 0, decompressLimited: 0, compressionRefused: 0,
            compressionConflicts: 0, compressionIgnored: 0, eventTimelineHeadersIgnored: 0,
            locOrderGaps: 0, locOrderForced: 0)
        rig.backend.scriptStatistics(.success(older))
        let statistics = try await rig.receiver.statistics()
        #expect(statistics.catalogRevision == 1 && statistics.locOrderForced == 0)
        let locmaf: [UInt64?] = [statistics.locmafObjectsRebuilt, statistics.locmafObjectsUndecodable,
                                 statistics.locmafObjectsExpired, statistics.locmafObjectsLate,
                                 statistics.locmafGroupsEvicted, statistics.locmafResets]
        #expect(locmaf.allSatisfy { $0 == nil }, "absent, never zero")
        rig.backend.scriptStatistics(.success(.init(objectsReceived: 1)))
        let v0 = try await rig.receiver.statistics()
        #expect(v0.catalogDrops == nil && v0.isCatalogComplete == nil && v0.catalogRevision == nil)
        #expect(v0.locmafResets == nil && v0.objectsReceived == 1)
        await rig.endpoint.close()
    }

    @available(macOS 13.0, iOS 16.0, tvOS 16.0, watchOS 9.0, *)
    @Test("Refusals stay exact, the latch does not gate a read, and a closed receiver or endpoint throws closed")
    func refusalsLatchAndClose() async throws {
        let rig = try StatisticsRig()
        let refusals: [MoQServiceError] = [.internalError(-9), .internalError(.min), .closed]
        for refusal in refusals {
            rig.backend.scriptStatistics(.failure(refusal))
            await #expect(throws: refusal) { _ = try await rig.receiver.statistics() }
        }
        rig.backend.scriptStatistics(.success(everyField()))
        rig.endpoint.interrupt()
        #expect(try await rig.receiver.statistics() == everyField())
        rig.endpoint.resume()
        await rig.receiver.close()
        await #expect(throws: MoQServiceError.closed) { _ = try await rig.receiver.statistics() }
        await rig.endpoint.close()
        await #expect(throws: MoQServiceError.closed) { _ = try await rig.receiver.statistics() }
        #expect(rig.backend.snapshot().statisticsCalls == 4, "no read after the receiver detached")
        #expect(rig.backend.snapshot().detachCalls == 1 && rig.backend.snapshot().violations.isEmpty)
    }
}
