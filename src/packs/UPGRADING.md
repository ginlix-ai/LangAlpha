# Upgrading a pack across contract versions

`CONTRACT.txt` beside this file lists everything a pack may rely on in the base, and its `version` line is `CONTRACT_VERSION` in `src/packs/__init__.py`.
A change that removes or alters a line of that catalog raises the version, and gets a section here.
So does an added line that asks something of a pack written before it: a newly reserved name, or a `required` or `implement` member of a class or web part the catalog already listed.
A variant bringing itself onto a newer base runs `python scripts/variant/contract.py --since <its pin>`, which prints the lines that changed and then the sections below for every version after the pin's.
Each version from 2 on has a `## <version>` section with at least one line in it: what changed in the contract, and what a pack does about it.
One sentence per line.
