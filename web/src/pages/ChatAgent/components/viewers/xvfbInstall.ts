import type { XvfbInstaller } from '../../utils/api/sandbox';

/** The one command that installs Xvfb for each package manager a machine may
 *  have. Shown as it is typed, so it is not translated; `other` has none. */
const XVFB_INSTALL_COMMANDS: Record<Exclude<XvfbInstaller, 'other'>, string> = {
  apt: 'sudo apt install xvfb',
  dnf: 'sudo dnf install xorg-x11-server-Xvfb',
  yum: 'sudo yum install xorg-x11-server-Xvfb',
  zypper: 'sudo zypper install xorg-x11-server-Xvfb',
  pacman: 'sudo pacman -S xorg-server-xvfb',
  apk: 'sudo apk add xvfb',
};

export function xvfbInstallCommand(installer: XvfbInstaller): string | null {
  return installer === 'other' ? null : XVFB_INSTALL_COMMANDS[installer];
}
