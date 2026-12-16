from pathlib import Path
source=Path('tests/common/mod.rs').read_text()
needle='''            JOIN_GROUP => {
                let (gid, member_id, instance, protocols, reason, ..) ='''
assert source.count(needle)==1
Path('join_fixture.rs').write_text(source.replace(needle,'''            JOIN_GROUP => {
                {
                    use std::io::Write;
                    let mut file = std::fs::OpenOptions::new().create(true).append(true)
                        .open(std::env::var_os("JOIN_WIRE").unwrap()).unwrap();
                    file.write_all(&header.api_version.to_be_bytes()).unwrap();
                    file.write_all(&(frame.len() as u32).to_be_bytes()).unwrap();
                    file.write_all(&frame).unwrap();
                }
                let (gid, member_id, instance, protocols, reason, ..) ='''))
