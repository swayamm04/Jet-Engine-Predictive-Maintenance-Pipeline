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

with open(r'e:\MPL\Notebook\01_data_understanding.ipynb', 'r', encoding='utf-8') as f:
    nb = json.load(f)

for c in nb['cells']:
    if c['cell_type'] == 'code':
        new_source = []
        for line in c['source']:
            new_line = line
            for old, new in mapping.items():
                new_line = new_line.replace(old, new)
            new_source.append(new_line)
        c['source'] = new_source

with open(r'e:\MPL\Notebook\01_data_understanding.ipynb', 'w', encoding='utf-8') as f:
    json.dump(nb, f, indent=1)
    print('Variables safely renamed across the notebook!')
