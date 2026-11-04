from typing import Dict, List, Optional, Tuple
from packaging.version import InvalidVersion, Version


def select_best_fixed_version(
    fixed_versions: List[str], pypi_versions: Dict[str, str]
) -> Tuple[Optional[str], Optional[str]]:
    if not fixed_versions or not pypi_versions:
        return None, None

    pypi_versions = {v: date for v, date in pypi_versions.items() if date}
    pypi_lower_map = {key.lower(): key for key in pypi_versions}
    normalized_versions = {}
    for key in pypi_versions:
        try:
            normalized_versions.setdefault(Version(key), key)
        except InvalidVersion:
            continue

    candidate_versions = []
    for fixed in fixed_versions:
        candidate = fixed if fixed in pypi_versions else pypi_lower_map.get(fixed.lower())
        if candidate is None:
            try:
                candidate = normalized_versions.get(Version(fixed))
            except InvalidVersion:
                continue
        if candidate is not None and candidate not in candidate_versions:
            candidate_versions.append(candidate)

    if not candidate_versions:
        return None, None

    parsed_versions = []
    unparsed_versions = []

    for v_str in candidate_versions:
        try:
            parsed_v = Version(v_str)
            is_prerelease = parsed_v.is_prerelease or parsed_v.is_devrelease
            parsed_versions.append((is_prerelease, parsed_v, v_str))
        except InvalidVersion:
            unparsed_versions.append(v_str)

    if parsed_versions:
        parsed_versions.sort(key=lambda item: (item[0], item[1]))
        selected_version = parsed_versions[0][2]
    else:
        selected_version = sorted(unparsed_versions)[0]

    return selected_version, pypi_versions.get(selected_version)
