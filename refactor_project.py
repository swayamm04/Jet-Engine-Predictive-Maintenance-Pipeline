import os
import glob
import json

mapping = {
    '"Altitude"': '"Altitude"',
    '"Mach"': '"Mach"',
    '"TRA"': '"TRA"',
    '"W32"': '"W32"',
    '"W31"': '"W31"',
    '"PCNfR_dmd"': '"PCNfR_dmd"',
    '"Nf_dmd"': '"Nf_dmd"',
    '"htBleed"': '"htBleed"',
    '"farB"': '"farB"',
    '"BPR"': '"BPR"',
    '"NRc"': '"NRc"',
    '"NRf"': '"NRf"',
    '"phi"': '"phi"',
    '"Ps30"': '"Ps30"',
    '"epr"': '"epr"',
    '"Nc"': '"Nc"',
    '"Nf"': '"Nf"',
    '"P30"': '"P30"',
    '"P15"': '"P15"',
    '"P2"': '"P2"',
    '"T50"': '"T50"',
    '"T30"': '"T30"',
    '"T24"': '"T24"',
    '"T2"': '"T2"',
    "'Altitude'": "'Altitude'",
    "'Mach'": "'Mach'",
    "'TRA'": "'TRA'",
    "'W32'": "'W32'",
    "'W31'": "'W31'",
    "'PCNfR_dmd'": "'PCNfR_dmd'",
    "'Nf_dmd'": "'Nf_dmd'",
    "'htBleed'": "'htBleed'",
    "'farB'": "'farB'",
    "'BPR'": "'BPR'",
    "'NRc'": "'NRc'",
    "'NRf'": "'NRf'",
    "'phi'": "'phi'",
    "'Ps30'": "'Ps30'",
    "'epr'": "'epr'",
    "'Nc'": "'Nc'",
    "'Nf'": "'Nf'",
    "'P30'": "'P30'",
    "'P15'": "'P15'",
    "'P2'": "'P2'",
    "'T50'": "'T50'",
    "'T30'": "'T30'",
    "'T24'": "'T24'",
    "'T2'": "'T2'"
}

def process_ipynb(filepath):
    with open(filepath, 'r', encoding='utf-8') as f:
        nb = json.load(f)
    changed = False
    for c in nb.get('cells', []):
        if c.get('cell_type') in ['code', 'markdown']:
            new_source = []
            for line in c.get('source', []):
                new_line = line
                for old, new in mapping.items():
                    new_line = new_line.replace(old, new)
                new_source.append(new_line)
                if new_line != line:
                    changed = True
            c['source'] = new_source
    if changed:
        with open(filepath, 'w', encoding='utf-8') as f:
            json.dump(nb, f, indent=1)
        print(f"Updated {filepath}")

def process_py(filepath):
    with open(filepath, 'r', encoding='utf-8') as f:
        content = f.read()
    
    new_content = content
    for old, new in mapping.items():
        new_content = new_content.replace(old, new)
        
    if new_content != content:
        with open(filepath, 'w', encoding='utf-8') as f:
            f.write(new_content)
        print(f"Updated {filepath}")

if __name__ == '__main__':
    root_dir = r"e:\MPL"
    for dirpath, dirnames, filenames in os.walk(root_dir):
        # skip virtual envs and git
        if '.venv' in dirpath or '.git' in dirpath or '__pycache__' in dirpath:
            continue
            
        for file in filenames:
            if file == "01_data_understanding.ipynb":
                continue # already done
            filepath = os.path.join(dirpath, file)
            if file.endswith('.ipynb'):
                process_ipynb(filepath)
            elif file.endswith('.py') and file != "rename.py" and file != "refactor_project.py" and file != "generate_notebook.py" and file != "prove_tuning.py":
                process_py(filepath)
    
    print("Project-wide refactoring complete.")
