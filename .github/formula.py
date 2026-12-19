import re
import sys
from pathlib import Path

version = sys.argv[1]
if not re.fullmatch(r"[0-9]+\.[0-9]+\.[0-9]+(?:[-.][a-zA-Z0-9.-]+)?", version):
    raise ValueError("invalid release version")

checksums = {}
for line in Path("dist/checksums.txt").read_text().splitlines():
    digest, archive = line.split()
    if not re.fullmatch("[0-9a-f]{64}", digest):
        raise ValueError("invalid checksum")
    checksums[archive] = digest

repo = "https://github.com/ericlitman/shhwitch"
print(f'''class Shhwitch < Formula
  desc "Rotate T3 Code accounts using provider quota windows"
  homepage "{repo}"
  version "{version}"''')
for system, os in [("macos", "darwin"), ("linux", "linux")]:
    print(f"\n  on_{system} do")
    for cpu, arch in [("arm", "arm64"), ("intel", "amd64")]:
        name = f"shhwitch_{version}_{os}_{arch}.tar.gz"
        print(f'''    on_{cpu} do
      url "{repo}/releases/download/v{version}/{name}"
      sha256 "{checksums[name]}"
    end''')
    print("  end")

print('''
  def install
    bin.install "shhwitch"
  end

  test do
    assert_match version.to_s, shell_output("#{bin}/shhwitch --version")
  end
end''')
