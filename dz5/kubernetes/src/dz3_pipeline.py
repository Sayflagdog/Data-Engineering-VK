import re

PATTERN = r'(^|[^a-zа-яё0-9])(dev[ -]*ops|дев[ -]*опс)([^a-zа-яё0-9]|$)'

EXPECTED_SHA = '303db922b541e4440906f5a7e8be32fb55e8808f950ffddb8c272f1548212a65'

def selected(row):
    return row.get('role', '').strip() == 'DevOps-инженер' or bool(re.search(PATTERN, row.get('name','').lower()))

def skills(value):
                                                                                      
    return sorted({s.strip(' \t\r\n').lower() for s in (value or '').split(';') if s.strip(' \t\r\n')})
