"""Exact focused Rust cases, with external peer server tests kept separate."""
import argparse
import json
import re
from collections import Counter
from pathlib import Path


class CaseInventoryError(ValueError):
    """The reviewed case inventory or compiled discovery has changed."""


class CaseExecutionError(ValueError):
    """The test process did not report the exact selected case results."""


SELECTORS = {
    'write_txn_markers_v2': ['--test', 'write_txn_markers_v2'],
    'share_offsets_v1': ['--test', 'share_offsets_v1'],
    'partitioner': ['--lib', 'partitioner::'],
    'sticky_partitioner': ['--test', 'sticky_partitioner'],
    'streams_protocol': ['--test', 'streams_protocol'],
}
EXTERNAL_PROBES = {
    'write_txn_markers_v2': ['serve_public_admin_probe'],
    'share_offsets_v1': ['serve_share_admin_probe'],
}
FIXTURE_CASES = {
    'write_txn_markers_v2': ['actual_apache_marker_fixtures_and_reverse_frames'],
    'share_offsets_v1': ['actual_apache_share_fixtures_and_reverse_frames'],
}


def load_suites(path):
    value = json.loads(path.read_text())
    if value.get('schema_version') != 1 or not isinstance(value.get('suites'), list):
        raise CaseInventoryError('unsupported case inventory')
    suites = value['suites']
    labels = [suite['label'] for suite in suites]
    if len(labels) != len(set(labels)) or set(labels) != set(SELECTORS):
        raise CaseInventoryError('missing, duplicate or unexpected focused suite')
    for suite in suites:
        label = suite['label']
        required = suite['required_cases']
        external = suite['external_probes']
        names = required + external
        if (suite['selector'] != SELECTORS[label] or not required
                or external != EXTERNAL_PROBES.get(label, [])
                or suite.get('fixture_cases') != FIXTURE_CASES.get(label, [])
                or not set(suite['fixture_cases']) <= set(required)
                or len(names) != len(set(names))
                or any(not isinstance(name, str) or not re.fullmatch(r'[A-Za-z_][A-Za-z_0-9:]*', name)
                       for name in names)):
            raise CaseInventoryError('invalid focused case inventory: ' + label)
    return suites


def selected_names(suite, discovered):
    expected = set(suite['required_cases'] + suite['external_probes'])
    actual = set(discovered)
    if len(discovered) != len(actual) or actual != expected:
        raise CaseInventoryError(
            f"{suite['label']}: missing={sorted(expected - actual)}, "
            f"unexpected={sorted(actual - expected)}, duplicates={len(discovered) != len(actual)}")
    # Match Cargo's discovery order while excluding only named external servers.
    return [name for name in discovered if name not in suite['external_probes']]


def verify_execution(row, data, errors, names):
    text = data.decode()
    summaries = re.findall(r'^test result: (ok|FAILED)\. (\d+) passed; (\d+) failed; (\d+) ignored;', text, re.M)
    reported = re.findall(r'^test ([A-Za-z_][A-Za-z_0-9:]*) \.\.\. (ok|FAILED|ignored(?:, [^\r\n]+)?)$', text, re.M)
    executed = [(name, status.split(', ', 1)[0]) for name, status in reported]
    expected = set(names)
    if len(names) != len(expected):
        raise CaseExecutionError('the selection contains duplicate case names')
    counts = Counter(name for name, _ in executed)
    duplicates = sorted(name for name, count in counts.items() if count > 1)
    if expected != counts.keys() or duplicates:
        raise CaseExecutionError(
            f'executed case identities differ: missing={sorted(expected - counts.keys())}, '
            f'unexpected={sorted(counts.keys() - expected)}, duplicates={duplicates}')
    passed = sum(s == 'ok' for _, s in executed)
    failed = sum(s == 'FAILED' for _, s in executed)
    ignored = sum(s == 'ignored' for _, s in executed)
    if summaries != [('ok' if failed == 0 else 'FAILED', str(passed), str(failed), str(ignored))]:
        raise CaseExecutionError('missing, duplicate or inconsistent test summary')
    if 'could not compile' in errors.decode() or 'error[E' in errors.decode():
        raise CaseExecutionError('compiler errors cannot qualify executed tests')
    return {'command_name': row['name'], 'actual_names': [n for n, _ in executed],
            'actual_results': executed, 'actual_passed': passed, 'actual_failed': failed,
            'actual_ignored': ignored, 'passed': row['exit_code'] == 0 and failed == ignored == 0}


def execution_flags(suite):
    flags = ['--', '--test-threads=1']
    if suite['fixture_cases']:
        flags.append('--include-ignored')
    for probe in suite['external_probes']:
        flags.extend(['--skip', probe])
    return flags


def diagnostic_summary(report):
    """Summarize the saved proof without reclassifying any case or command."""
    summary = dict(report['failure'] or {})
    summary.update(passed=report['passed'], actual_passed_tests=report['actual_passed_tests'],
                   expected_unique_tests=report['expected_unique_tests'])
    if report['passed']:
        return summary
    summary['failed_suites'] = []
    for suite in report['suites']:
        if suite['passed']:
            continue
        fields = ('suite', 'command_name', 'expected_count', 'actual_passed',
                  'setup_failure', 'detail', 'java_reverse_failure')
        detail = {key: suite[key] for key in fields if key in suite}
        detail['case_results'] = {name: status for name, status in suite['actual_results'] if status != 'ok'}
        summary['failed_suites'].append(detail)
    summary['failed_commands'] = [
        {key: row[key] for key in ('name', 'exit_code', 'trigger')}
        for row in report['commands'] if row['exit_code'] != 0 or row['trigger']
    ]
    if report.get('java_fixture_setup_failure'):
        summary['java_fixture_setup_failure'] = report['java_fixture_setup_failure']
    if (report.get('java_fixture_proof') or {}).get('final_failure'):
        summary['java_fixture_final_failure'] = report['java_fixture_proof']['final_failure']
    return summary


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description='Show the result of a saved client capability validation report.')
    parser.add_argument('validation_json', type=Path)
    report = json.loads(parser.parse_args().validation_json.read_text())
    print(json.dumps(diagnostic_summary(report), indent=2))
    raise SystemExit(0 if report['passed'] else 1)
