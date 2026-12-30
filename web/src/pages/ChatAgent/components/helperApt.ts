// Use a specific pin for every architecture. A general '*' pin can be
// overridden by APT::Default-Release. The helper exception must come first.
const policy = String.raw`printf '%s\n' 'Package: langalpha-helper:any' 'Pin: origin packages.langalpha.ai' 'Pin-Priority: 500' '' 'Package: *:any' 'Pin: origin packages.langalpha.ai' 'Pin-Priority: -1'`;
const preferences = '/etc/apt/preferences.d/00-langalpha-helper.pref';
const source = '/etc/apt/sources.list.d/langalpha-helper.sources';

// Pin the deb822 source (including its signing key) independently of the download.
export const installHelper = [
  'source_file=$(mktemp)',
  'curl -q -fsSL https://packages.langalpha.ai/apt/langalpha-helper.sources -o "$source_file"',
  'echo "9dfea6012ef1fec0e11acf33e546f4a99b054f04fc0f46b05ed9df370edcefaa  $source_file" | sha256sum -c -',
  `${policy} | sudo install -m 644 /dev/stdin ${preferences}`,
  `sudo install -m 644 "$source_file" ${source}`,
  'rm "$source_file"',
  'sudo apt update',
  'sudo apt install langalpha-helper',
].join(' && ');

// Machines enrolled before the pin was added must update their source
// settings before using the feed alongside distribution packages.
export const checkHelperPolicy = `(test ! -e ${source} || ${policy} | cmp - ${preferences})`;

/** Moves an installed helper to the feed's newest, and nothing else. */
export const updateHelper = 'sudo apt update && sudo apt install --only-upgrade langalpha-helper';
