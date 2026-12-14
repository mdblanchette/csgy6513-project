"""Stream every file inside a zip into an HDFS folder, without unpacking it on local disk first.

Usage: python3 zip_to_hdfs.py <local zip> <hdfs folder>
Prints each file's unzipped size, the total, the zip-to-CSV size ratio, and the first file's header line.
"""
import os
import subprocess
import sys
import zipfile

zip_path, dest = sys.argv[1], sys.argv[2]
total = 0
with zipfile.ZipFile(zip_path) as z:
    members = [m for m in z.infolist() if not m.is_dir()]
    for i, m in enumerate(members):
        name = m.filename.rsplit("/", 1)[-1]
        if i == 0:
            with z.open(m) as src:
                print("header:", src.readline().decode("utf-8", "replace").strip(), flush=True)
        put = subprocess.Popen(["hdfs", "dfs", "-put", "-f", "-", f"{dest}/{name}"], stdin=subprocess.PIPE)
        with z.open(m) as src:
            while True:
                chunk = src.read(8 << 20)
                if not chunk:
                    break
                put.stdin.write(chunk)
        put.stdin.close()
        if put.wait() != 0:
            sys.exit(f"hdfs put FAILED for {name}")
        total += m.file_size
        print(f"  {name}: {m.file_size / 1e9:.2f} GB", flush=True)
zipped = os.path.getsize(zip_path)
print(f"{len(members)} files, {total / 1e9:.2f} GB unzipped from {zipped / 1e9:.2f} GB zipped "
      f"(ratio {total / zipped:.1f}x)", flush=True)
