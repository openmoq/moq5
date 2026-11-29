"""Lossless endpoint TLS preference mapping, independent of provider support."""

from dataclasses import FrozenInstanceError
import gc
import inspect
import unittest

import moq5
from moq5 import _native
from test_sender import authority_program, sdk_authority


class EndpointTLSGroupTests(unittest.TestCase):
    def setUp(self):
        gc.collect()
        _native._test_reset()

    @staticmethod
    def native_args():
        return (b"https://fixture.invalid/moq", 0, 0, (), b"", b"", b"", 0, 0, 0, 0)

    def test_named_constants_and_optional_frozen_value(self):
        self.assertIs(type(moq5.TLS_GROUP_X25519), int)
        self.assertIs(type(moq5.TLS_GROUP_SECP256R1), int)
        self.assertEqual(moq5.TLS_GROUP_X25519, 0x001d)
        self.assertEqual(moq5.TLS_GROUP_SECP256R1, 0x0017)
        self.assertEqual(moq5.TLS_GROUP_X25519, _native.constants["TLS_GROUP_X25519"])
        self.assertEqual(moq5.TLS_GROUP_SECP256R1, _native.constants["TLS_GROUP_SECP256R1"])
        parameter = inspect.signature(moq5.EndpointConfig).parameters["preferred_tls_group"]
        self.assertEqual(parameter.kind, inspect.Parameter.KEYWORD_ONLY)
        self.assertIsNone(parameter.default)
        config = moq5.EndpointConfig(url="https://fixture.invalid/moq")
        self.assertIsNone(config.preferred_tls_group)
        with self.assertRaises(FrozenInstanceError):
            config.preferred_tls_group = 7

    def test_presence_and_all_value_bits_reach_the_native_config(self):
        for group in (None, moq5.TLS_GROUP_X25519, moq5.TLS_GROUP_SECP256R1,
                      0x8001, 65535, 0):
            with self.subTest(group=group):
                config = moq5.EndpointConfig(url="https://fixture.invalid/moq",
                                             preferred_tls_group=group)
                with moq5.Endpoint.connect(config):
                    observed = _native._test_config()
                    self.assertEqual(observed["has_preferred_tls_group"], group is not None)
                    self.assertEqual(observed["preferred_tls_group"], 0 if group is None else group)
                    self.assertTrue(observed["full_size"])
                    self.assertEqual(observed["backend"], int(moq5.Backend.AUTO))
                    self.assertFalse(observed["insecure_skip_verify"])
                handle = _native.connect(*self.native_args(), group)
                try:
                    observed = _native._test_config()
                    self.assertEqual(observed["has_preferred_tls_group"], group is not None)
                    self.assertEqual(observed["preferred_tls_group"], 0 if group is None else group)
                finally:
                    _native.close(handle)

    def test_old_direct_call_arity_and_explicit_absence(self):
        for tail in ((), (None,)):
            handle = _native.connect(*self.native_args(), *tail)
            try:
                observed = _native._test_config()
                self.assertFalse(observed["has_preferred_tls_group"])
                self.assertEqual(observed["preferred_tls_group"], 0)
            finally:
                _native.close(handle)

    def test_invalid_model_and_native_values_have_no_effect(self):
        for value, error in ((-1, ValueError), (65536, ValueError), (2**80, ValueError),
                             (True, TypeError), (False, TypeError), (1.0, TypeError),
                             ("29", TypeError)):
            with self.subTest(value=value):
                with self.assertRaisesRegex(error, "preferred_tls_group"):
                    moq5.EndpointConfig(url="https://fixture.invalid/moq",
                                        preferred_tls_group=value)
                with self.assertRaisesRegex(error, "preferred_tls_group"):
                    _native.connect(*self.native_args(), value)
                self.assertEqual(_native._test_counts(), (0, 0, 0))
        # A rejected activation must not leave a handle that prevents connect.
        handle = _native.connect(*self.native_args(), 65535)
        _native.close(handle)
        self.assertEqual(_native._test_counts(), (1, 1, 1))

    def test_native_refusal_codes_survive_the_public_call(self):
        for group, code in ((0, _native.constants["ERR_INVAL"]),
                            (0x8001, _native.constants["ERR_UNSUPPORTED"])):
            with self.subTest(group=group):
                _native._test_connect_result(code)
                config = moq5.EndpointConfig(url="https://fixture.invalid/moq",
                                             preferred_tls_group=group)
                with self.assertRaises(moq5.MoqError) as raised:
                    moq5.Endpoint.connect(config)
                self.assertEqual(raised.exception.code, code)
                self.assertEqual(raised.exception.operation, "connect")
                self.assertIsInstance(raised.exception.__cause__, _native.Error)
                self.assertEqual(raised.exception.__cause__.args[0], code)
                self.assertEqual(_native._test_counts(), (0, 0, 0))

    def test_initializer_mirror_matches_the_real_sdk(self):
        command = authority_program()
        self.assertIsNotNone(command, "the SDK authority program was not built")
        authority = sdk_authority([*command, "endpoint"])
        config = moq5.EndpointConfig(url="https://fixture.invalid/moq")
        with moq5.Endpoint.connect(config):
            observed = _native._test_config()
        self.assertEqual(authority["cfg_size"], observed["struct_size"])
        self.assertEqual(authority["struct_size"], observed["struct_size"])
        self.assertEqual(authority["has_preferred_tls_group"], int(observed["has_preferred_tls_group"]))
        self.assertEqual(authority["preferred_tls_group"], observed["preferred_tls_group"])
        self.assertEqual(authority["tls_group_x25519"], moq5.TLS_GROUP_X25519)
        self.assertEqual(authority["tls_group_secp256r1"], moq5.TLS_GROUP_SECP256R1)
