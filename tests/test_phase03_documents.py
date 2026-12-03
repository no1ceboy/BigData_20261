"""Checks final preparation links, task ownership and dependency milestones."""
import re
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]


class PreparationDocumentsTest(unittest.TestCase):
    def test_relative_file_links(self):
        files = [ROOT/'README.md', ROOT/'AGENTS.md']
        for folder in ('docs', 'reports', 'tests/fixtures'):
            files.extend((ROOT/folder).rglob('*.md'))
        for path in files:
            for target in re.findall(r'\]\(([^\s)]+)\)', path.read_text(encoding='utf-8')):
                if '://' in target or target.startswith(('#', '/', '<')):
                    continue
                self.assertTrue((path.parent/target.split('#')[0]).exists(), (path, target))

    def test_index_owners_and_dependency_milestones(self):
        tasks = {p.stem: p.read_text(encoding='utf-8') for p in (ROOT/'docs/tasks').glob('*.md')
                 if re.fullmatch(r'[A-Z]\d\d', p.stem)}
        index = (ROOT/'docs/task-index.md').read_text(encoding='utf-8')
        rows = {re.match(r'\| \[([A-Z]\d\d)\]', line).group(1): line.split(' | ')
                for line in index.splitlines() if re.match(r'\| \[([A-Z]\d\d)\]', line)}
        self.assertEqual(set(tasks), set(rows))
        self.assertEqual(len(tasks), 27)
        graph = {}
        for key, text in tasks.items():
            owner = re.search(r'Owner: (.*?)\. Phase:', text).group(1)
            self.assertEqual(owner, rows[key][2], key)
            start = re.search(r'Development dependencies: ([^.]+)\.', text).group(1)
            acceptance = re.search(r'Acceptance dependencies: ([^.]+)\.', text).group(1)
            deps = set(re.findall(r'\b[A-Z]\d\d\b', start+' '+acceptance))
            final = re.search(r'Final-dataset evidence gate: ([A-Z]\d\d)', text)
            if final:
                deps.add(final.group(1))
            index_deps = set(re.findall(r'\b[A-Z]\d\d\b', rows[key][5]))
            self.assertEqual(deps, index_deps, key)
            self.assertTrue(deps <= tasks.keys(), key)
            graph[key] = deps
        def walk(key, stack):
            self.assertNotIn(key, stack, stack+[key])
            for dep in graph[key]:
                walk(dep, stack+[key])
        for key in graph:
            walk(key, [])


if __name__ == '__main__':
    unittest.main()
