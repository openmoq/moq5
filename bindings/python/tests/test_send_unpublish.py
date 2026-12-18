"""A non-final stop as a REQUEST: Sender.request_unpublish() -> None.

Scope: ONE asynchronous request that the sender stop publishing without
ending the broadcast. Not a completion, not a flush, not a drain and not
sender destruction.

The contract, from service/include/moq/media_sender.h
(moq_media_sender_unpublish): no END_OF_TRACK, no new catalog generation and
no isComplete are sent. Later, on the network thread, the media already
queued for a track with demand is sent and each track's publication and
subscriptions end with Track Ended, the catalog's last; queued media nobody
receives is discarded and counted. Nothing is removed: the tracks and their
handles stay registered. Legal only after readiness; IDEMPOTENT; refused
with WRONG_STATE after completion, and completion is refused after it.
Documented results: OK, INVAL (NULL sender), WRONG_STATE, CLOSED (terminal),
INTERRUPTED (latch set).

The Python mapping this file declares:

    native OK          -> None
    every other code   -> MoqError(code, "request_unpublish")

There is no retryable value: the request has no documented WOULD_BLOCK.
Unlike request_complete(), an accepted request records nothing in the
binding, because the service removes nothing: `SendTrack.removed` stays
False.

A scripted fake proves the BINDING's mapping, identity, guards and lack of
side effects. What the service sends on the wire belongs to the native
suites, which drive the public unpublish over a real peer.
"""

import gc
import threading
import unittest

import moq5
from moq5 import _native

import test_foundation as foundation  # noqa: F401

NS = (b"svc", b"demo")

OK = 0
INVAL = -2
CLOSED = -4
WRONG_STATE = -5
WOULD_BLOCK = -8
INTERRUPTED = -13
UNKNOWN_CODE = -12345


class UnpublishFixtureBase(unittest.TestCase):
    def setUp(self):
        gc.collect()
        _native._test_reset()
        _native._test_sender_reset()
        _native._test_send_track_reset()
        _native._test_complete_reset()
        _native._test_unpublish_reset()

    def tearDown(self):
        _native._test_unpublish_reset()
        _native._test_complete_reset()

    def connect(self):
        return moq5.Endpoint.connect(
            moq5.EndpointConfig(url="moqt://fixture.invalid"))

    def attach(self, endpoint):
        return moq5.Sender.attach(
            endpoint,
            moq5.SenderConfig(namespace=NS,
                              backpressure=moq5.Backpressure.DROP_GROUP))

    def track(self, sender, name):
        return sender.add_track(moq5.SendTrackConfig(
            name=name, media_type=moq5.MediaType.VIDEO,
            packaging=moq5.Packaging.RAW, codec=b"av01", bitrate=1_500_000))

    def live(self):
        """An attached sender, closed by the row's cleanup."""
        endpoint = self.connect()
        sender = self.attach(endpoint)
        self.addCleanup(endpoint.close)
        self.addCleanup(sender.close)
        return endpoint, sender


class UnpublishSurfaceTests(UnpublishFixtureBase):
    def test_a_the_surface_and_its_bridge_are_present(self):
        self.assertTrue(callable(getattr(moq5.Sender, "request_unpublish", None)),
                        "moq5.Sender.request_unpublish is missing")
        self.assertTrue(callable(getattr(_native, "sender_unpublish", None)),
                        "_native.sender_unpublish is missing")

    def test_b_one_request_reaches_the_exact_sender(self):
        endpoint, sender = self.live()
        self.track(sender, b"one")
        log_before = len(_native._test_sender_log())
        self.assertIsNone(sender.request_unpublish(),
                          "the request returned a value; it is None")
        self.assertEqual(_native._test_unpublish_counts()["entries"], 1,
                         "the request did not make exactly one native call")
        self.assertEqual(_native._test_unpublish_target(),
                         {"sender_index": 0, "sender_null": False},
                         "another sender was stopped")
        self.assertEqual(_native._test_sender_log()[log_before:], ("unpublish",),
                         "the request performed other service operations")
        self.assertEqual(_native._test_complete_counts()["entries"], 0,
                         "the request asked for a completion")

    def test_c_the_tracks_owner_and_endpoint_are_kept(self):
        endpoint, sender = self.live()
        track = self.track(sender, b"one")
        sender.request_unpublish()
        self.assertIs(track.removed, False,
                      "the request reported a removal the service never made")
        self.assertIs(_native._test_send_track_state(0)["removed"], False)
        self.assertIs(sender.closed, False, "the request closed the sender")
        self.assertIs(sender.endpoint, endpoint)
        self.assertIs(endpoint.closed, False, "the request closed the endpoint")
        self.assertIs(track.sender, sender)
        self.assertEqual(track.name, b"one")


class UnpublishOutcomeTests(UnpublishFixtureBase):
    def test_a_the_documented_refusals_raise_with_their_codes(self):
        endpoint, sender = self.live()
        for name, code in (("pre-ready or after completion", WRONG_STATE),
                           ("interrupted", INTERRUPTED),
                           ("terminal", CLOSED),
                           ("null sender", INVAL),
                           ("unknown", UNKNOWN_CODE),
                           ("unexpected would-block", WOULD_BLOCK)):
            with self.subTest(case=name, code=code):
                _native._test_unpublish_reset()
                _native._test_unpublish_result(code)
                with self.assertRaises(moq5.MoqError) as caught:
                    sender.request_unpublish()
                self.assertEqual(caught.exception.code, code,
                                 "the signed native code was not preserved")
                self.assertEqual(caught.exception.operation, "request_unpublish")
                self.assertEqual(_native._test_unpublish_counts()["entries"], 1,
                                 "the refusal was retried")

    def test_b_a_repeat_is_its_own_native_call(self):
        endpoint, sender = self.live()
        self.assertIsNone(sender.request_unpublish())
        self.assertIsNone(sender.request_unpublish())
        counts = _native._test_unpublish_counts()
        self.assertEqual(counts["entries"], 2,
                         "the binding short-circuited the repeat instead of "
                         "asking the service")
        self.assertEqual(counts["accepted"], 1)

    def test_c_idempotence_does_not_erase_a_later_refusal(self):
        endpoint, sender = self.live()
        self.assertIsNone(sender.request_unpublish())
        _native._test_unpublish_result(CLOSED)
        with self.assertRaises(moq5.MoqError) as caught:
            sender.request_unpublish()
        self.assertEqual(caught.exception.code, CLOSED,
                         "an earlier acceptance turned a refusal into success")


class UnpublishGuardTests(UnpublishFixtureBase):
    def test_a_the_request_takes_no_arguments(self):
        endpoint, sender = self.live()
        for args in ((None,), (1,), (sender,)):
            with self.subTest(arity=len(args)):
                with self.assertRaises(TypeError):
                    sender.request_unpublish(*args)
        self.assertEqual(_native._test_unpublish_counts()["entries"], 0,
                         "a wrong-shaped call reached the service")

    def test_b_a_closed_sender_is_refused_before_native_entry(self):
        endpoint = self.connect()
        self.addCleanup(endpoint.close)
        sender = self.attach(endpoint)
        sender.close()
        with self.assertRaises(RuntimeError):
            sender.request_unpublish()
        self.assertEqual(_native._test_unpublish_counts()["entries"], 0,
                         "a closed owner reached the service")

    def test_c_a_foreign_thread_is_refused_before_native_entry(self):
        endpoint, sender = self.live()
        refused = []

        def other():
            try:
                sender.request_unpublish()
            except RuntimeError:
                refused.append(True)
            except BaseException:                 # noqa: BLE001
                refused.append(False)
            else:
                refused.append(None)

        worker = threading.Thread(target=other)
        worker.start()
        worker.join(10.0)
        self.assertFalse(worker.is_alive(), "the foreign call did not return")
        self.assertEqual(refused, [True], "a foreign thread was not refused")
        self.assertEqual(_native._test_unpublish_counts()["entries"], 0,
                         "a foreign thread reached the service")

    def test_d_the_private_bridge_keeps_its_own_guards(self):
        endpoint, sender = self.live()
        for args in ((), (object(),), (None,),
                     (getattr(sender, "_Sender__handle"), object())):
            with self.subTest(arity=len(args)):
                with self.assertRaises((TypeError, ValueError)):
                    _native.sender_unpublish(*args)
        self.assertEqual(_native._test_unpublish_counts()["entries"], 0,
                         "a wrong-shaped bridge call reached the service")


if __name__ == "__main__":
    unittest.main()
