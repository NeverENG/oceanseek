#!/usr/bin/env python3
"""Read-only macro-block inventory for a single OceanSeek observer and user LS."""

import ipaddress
import json
import os
import re
import subprocess
import sys


def query(client, sql):
    # Clients are executables accepting one SQL argument and returning TSV.
    result = subprocess.check_output([os.environ[client], sql], text=True)
    return [row.split("\t") for row in result.splitlines()]


def inventory(name, observer, port, ls):
    if not re.fullmatch(r"ofs-bench-[a-z0-9_]+", name):
        raise ValueError("expected a generated benchmark name")
    names = [name] + [f"{name}-{index}" for index in range(3)]
    workspaces = ",".join(f"'{item}'" for item in names)
    volumes = query(
        "OCEANFS_TENANT_SQL",
        f"""
        SELECT effective_tenant_id(), LOWER(HEX(volume_id)), workspace
        FROM oceanfs_catalog.volumes WHERE workspace IN ({workspaces})""",
    )
    if {row[2] for row in volumes} not in ({name}, set(names)):
        raise ValueError("expected the base or all four published volumes")
    tenant = int(volumes[0][0])
    owners = {f"ofs_v_{int(v, 16):032x}": w for _, v, w in volumes}
    databases = ",".join(f"'{db}'" for db in owners)
    tablets = query(
        "OCEANFS_SYS_SQL",
        f"""
        SELECT t.tablet_id, d.database_name FROM oceanbase.__all_virtual_table t
        JOIN oceanbase.__all_virtual_database d USING (tenant_id, database_id)
        WHERE t.tenant_id={tenant} AND d.database_name IN ({databases})""",
    )
    ids = {int(tablet): owners[db] for tablet, db in tablets}
    if len(ids) != 4 * len(volumes) or 0 in ids:
        raise ValueError("expected entries, files and both LOB tablets per volume")
    rows = query(
        "OCEANFS_SYS_SQL",
        f"""
        SELECT /*+ query_timeout(120000000) */ tablet_id, macro_block_id, occupy_size
        FROM oceanbase.__all_virtual_tablet_sstable_macro_info
        WHERE svr_ip='{ipaddress.ip_address(observer)}' AND svr_port={int(port)}
        AND tenant_id={tenant} AND ls_id={int(ls)}
        AND tablet_id IN ({",".join(map(str, ids))})""",
    )
    base_blocks = {block for tablet, block, _ in rows if ids[int(tablet)] == name}
    branch_bytes = 0
    reused = 0
    sizes = {}
    total = 0
    seen = set()
    for tablet, block, size in rows:
        size = int(size)
        if not block.startswith("{[") or sizes.setdefault(block, size) != size:
            raise ValueError("missing or inconsistent physical block identity")
        if ids[int(tablet)] != name:
            branch_bytes += size
            if block in base_blocks:
                reused += size
        seen.add(int(tablet))
        total += size
    if seen != set(ids) or not total:
        raise ValueError(
            "incomplete SSTable coverage, check flush, fork, observer and LS"
        )
    unique = sum(sizes.values())
    return {
        "volumes": len(volumes),
        "references": len(rows),
        "blocks": len(sizes),
        "base_blocks": len(base_blocks),
        "base_shared_major_blocks": sum(
            "obj_type_str=SHARED_MAJOR_" in block for block in base_blocks
        ),
        "referenced_bytes": total,
        "unique_bytes": unique,
        "branch_bytes": branch_bytes,
        "reused_bytes": reused,
        "branch_reuse": reused / branch_bytes if branch_bytes else None,
    }


if __name__ == "__main__":
    print(json.dumps(inventory(*sys.argv[1:])))
