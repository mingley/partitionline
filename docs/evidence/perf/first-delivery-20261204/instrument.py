"""Insert three Fetch timers into an extracted comparison crate."""
import sys
from pathlib import Path


def instrument(path):
    source = path.read_text()
    edits = [
        ("                let applied = self\n                    .apply_fetch_body(",
         "                let profile_start = std::time::Instant::now();\n                let applied = self\n                    .apply_fetch_body("),
        ("                if applied.is_err() {",
         '                eprintln!("apply {} {}", out.len(), profile_start.elapsed().as_nanos());\n                if applied.is_err() {'),
        ("        note_fetch_records(&mut self.last_fetch_records, recs.len());",
         "        let start = std::time::Instant::now();\n        let count = recs.len();\n        note_fetch_records(&mut self.last_fetch_records, recs.len());"),
        ("        self.drain_pending().await\n    }\n\n    fn take_fetch_records",
         '        let staged = start.elapsed().as_nanos();\n        let result = self.drain_pending().await;\n        eprintln!("first-drain {} {} {} {}", count, result.len(), staged, start.elapsed().as_nanos());\n        result\n    }\n\n    fn take_fetch_records'),
    ]
    for old, new in edits:
        if source.count(old) != 1:
            raise ValueError(f"unexpected consumer source around {old!r}")
        source = source.replace(old, new)
    path.write_text(source)


if __name__ == "__main__":
    instrument(Path(sys.argv[1]))
