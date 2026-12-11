"""Synthetic fail-closed fixtures; these tests do not qualify Windows."""
import importlib.util
import unittest
from pathlib import Path
from unittest import mock

SPEC = importlib.util.spec_from_file_location(
    'windows_report', Path(__file__).resolve().parents[2] / 'scripts/report-windows.py')
REPORT = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(REPORT)


def versions():
    return {'system': 'Windows', 'machine': 'AMD64', 'pointer_bits': 64,
            'rustc_host': 'x86_64-pc-windows-msvc', 'requested_toolchain': 'stable',
            'rustc_release': '1.99.0', 'python_version': '3.13.1',
            'python_utf8_mode': 1,
            'bash_version': '5.2.37(1)-release', 'openssl_version': 'OpenSSL 3.5.0 fixture',
            'openssl_executable': r'C:\fixture\openssl.exe',
            'bash_executable': r'C:\fixture\bash.exe',
            'windows_version': '10.0.fixture', 'source_sha': '0' * 40}


class WindowsReportTest(unittest.TestCase):
    def test_openssl_selection_survives_git_bash_path_shadowing(self):
        directories = [str(Path.cwd() / d) for d in ('Git', 'broken', 'Program Files/OpenSSL')]

        def locate(path):
            return path + '.exe'

        with (mock.patch.object(REPORT.os, 'get_exec_path', return_value=directories),
              mock.patch.object(REPORT.shutil, 'which', side_effect=locate),
              mock.patch.object(REPORT.BASE, 'command') as command):
            command.side_effect = ['OpenSSL 4.0.0', OSError('broken'), 'OpenSSL 3.6.5']
            self.assertEqual(REPORT.openssl_directory(), directories[-1])
            command.assert_called_with(str(Path(directories[-1]) / 'openssl.exe'), 'version')
            command.side_effect = None
            command.return_value = 'LibreSSL 3.3.6'
            with self.assertRaisesRegex(ValueError, 'OpenSSL 3'):
                REPORT.openssl_directory()

    def test_valid_native_fixture_and_artifact_identity(self):
        data = versions()
        REPORT.validate_versions(data)
        name = REPORT.artifact_name(data, 'tests4-4-snips2')
        self.assertIn('rust1.99.0-os10.0.fixture-ssl3.5.0-py3.13.1-utf81-bash5.2.37', name)
        self.assertIn('tests4-4-snips2', name)

    def test_cross_build_emulation_wrong_arch_or_compiler_rejected(self):
        for field, value in [('system', 'Linux'), ('machine', 'ARM64'),
                             ('pointer_bits', 32), ('rustc_host', 'x86_64-pc-windows-gnu'),
                             ('rustc_release', '1.86.0'), ('requested_toolchain', 'nightly')]:
            with self.subTest(field=field):
                data = versions(); data[field] = value
                with self.assertRaises(ValueError): REPORT.validate_versions(data)

    def test_missing_prerequisite_or_identity_is_not_a_green_skip(self):
        for field, value in [('python_version', '3.9.1'), ('python_utf8_mode', 0), ('bash_version', '3.2.1'),
                             ('openssl_version', 'LibreSSL 3.3.6'), ('source_sha', ''),
                             ('windows_version', ''), ('openssl_executable', ''),
                             ('bash_executable', '')]:
            with self.subTest(field=field):
                data = versions(); data[field] = value
                with self.assertRaises(ValueError): REPORT.validate_versions(data)

    def test_shared_runtime_parser_requires_all_public_tls_paths(self):
        output = '\n'.join('test '+name+' ... ok' for name in REPORT.BASE.REQUIRED_TESTS)
        output += '\ntest result: ok. 4 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out;\n'
        self.assertEqual(REPORT.BASE.test_counts(output)['passed'], 4)
        for name in REPORT.BASE.REQUIRED_TESTS:
            with self.assertRaises(ValueError):
                REPORT.BASE.test_counts(output.replace('test '+name+' ... ok', 'test '+name+' ... ignored'))


if __name__ == '__main__':
    unittest.main()
