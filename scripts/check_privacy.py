"""Reject manuscript formats, private paths, personal contact data and unapproved credits."""
from pathlib import Path
import subprocess,re,sys
root=Path(__file__).resolve().parents[1]
names=subprocess.check_output(['git','ls-files','-z'],cwd=root).decode().split('\0')
bad=[]
for name in filter(None,names):
 path=Path(name)
 if path.suffix.lower() in {'.docx','.pdf','.tex','.log','.zip'}:
  bad.append((name,'restricted file format'));continue
 if any(part in {'raw','private','extracted-text','__pycache__','.venv','.mpl-cache'} for part in path.parts):
  bad.append((name,'restricted directory'));continue
 if path.suffix.lower()=='.png':continue
 text=(root/path).read_text(errors='replace')
 checks=[
  (r'/(?:Users|home)/[A-Za-z0-9_ .-]+/','local personal path'),
  (r'(?i)\b[A-Z0-9._%+-]+@[A-Z0-9.-]+\.[A-Z]{2,}\b','contact address'),
  (r'(?i)co[-]authored[-]by','unapproved credit trailer'),
  (r'(?i)\b(?:code[x]|open[a]i)\b','unapproved contributor label'),
  (r'github_pat_[A-Za-z0-9_]+|gh[pousr]_[A-Za-z0-9]{20,}','credential pattern')
 ]
 for pattern,reason in checks:
  if re.search(pattern,text):bad.append((name,reason))
if bad:
 for n,why in bad:print(f'FAIL {n}: {why}',file=sys.stderr)
 sys.exit(1)
print(f'PASS: {len(list(filter(None,names)))} tracked files; no restricted artifacts or private-contact patterns.')
