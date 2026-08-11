import ast, pathlib
bad = 0
n = 0
for f in pathlib.Path('rag_pipeline').rglob('*.py'):
    if 'venv' in f.parts or '__pycache__' in f.parts:
        continue
    n += 1
    try:
        ast.parse(f.read_text(encoding='utf-8'))
    except SyntaxError as e:
        bad += 1
        print('ERR', f, e)
print('parsed', n, 'files,', bad, 'errors')
