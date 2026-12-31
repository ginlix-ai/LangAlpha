"""The SSH machine models of a computer: its key, probe, pairing and details."""

from datetime import datetime
from typing import Any, List, Literal, Optional, get_args

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

from harness.core.sandbox.runtime import RuntimeHealth
from src.config.product import get_product
from src.config.ssh_release import RuntimeOption
from src.server.contracts.tunnel_health import Health


class ComputerSSHKeyResponse(BaseModel):
    """The caller's SSH client key, which every machine they add must trust."""

    public_key: str = Field(description="OpenSSH public key line")
    fingerprint: str = Field(description="SHA256 fingerprint of the public key")
    authorized_keys_command: str = Field(
        description=(
            "A shell command that adds the key to the login account's "
            "authorized_keys, run once on the machine"
        )
    )


class ComputerLimits(BaseModel):
    """The most of a machine its agent may use; None leaves that unlimited."""

    model_config = ConfigDict(extra="forbid")

    memory_gb: Optional[int] = Field(None, ge=2, le=4096)
    cores: Optional[int] = Field(None, ge=1, le=1024)


class ComputerRuntimeChoice(BaseModel):
    """A release profile and permission to use matching files on this login."""

    runtime_profile: Literal["full", "minimal"] = "full"
    reuse_dependencies: bool = False


class RuntimeSelection(BaseModel):
    """An explicit list of additions. An empty list requests the Full preset."""

    options: list[RuntimeOption] = Field(max_length=len(get_args(RuntimeOption)))

    @property
    def selection(self) -> tuple[RuntimeOption, ...]:
        keys = tuple(sorted(set(self.options)))
        return () if len(keys) == len(get_args(RuntimeOption)) else keys


class RuntimePackage(BaseModel):
    name: str
    version: str
    source: str | None
    rejected: str | None


class RuntimeReceipt(BaseModel):
    packages: list[RuntimePackage]
    downloaded: int
    saved: int


SystemProgramName = Literal[
    "curl", "tar", "unzip", "git", "make", "Xvfb", "ffmpeg", "pdftotext"
]


class SystemProgram(BaseModel):
    name: SystemProgramName
    status: Literal["ready", "missing", "failed"]
    path: str | None = Field(max_length=256)
    package: str | None = Field(max_length=128)
    version: str | None = Field(max_length=128)

    @model_validator(mode="after")
    def check_location(self) -> "SystemProgram":
        if self.status == "missing":
            if any(
                value is not None for value in (self.path, self.package, self.version)
            ):
                raise ValueError("Missing program with installation details")
        elif self.path != f"/usr/bin/{self.name}":
            raise ValueError("Unexpected system program path")
        return self


class SystemDependencies(BaseModel):
    helper_version: str = Field(min_length=1, max_length=64)
    apt: bool
    programs: list[SystemProgram] = Field(max_length=len(get_args(SystemProgramName)))

    @field_validator("programs")
    @classmethod
    def complete_inventory(cls, programs: list[SystemProgram]) -> list[SystemProgram]:
        if {p.name for p in programs} != set(get_args(SystemProgramName)):
            raise ValueError("Expected each system program exactly once")
        return programs


class RuntimeDetails(BaseModel):
    executable: str
    binary: str
    version: str
    managed: bool
    system_available: bool
    chrome: str | None
    installed: dict[str, str]
    options: dict[RuntimeOption, list[str]]
    receipt: RuntimeReceipt | None

    @field_validator("receipt", mode="before")
    @classmethod
    def optional_receipt(cls, value):
        # A damaged or older receipt must not hide the live environment.
        try:
            return RuntimeReceipt.model_validate(value) if value else None
        except ValueError:
            return None


class RuntimePreview(BaseModel):
    download_bytes: int
    reused: int
    system_python: bool
    estimated: bool


class RuntimeDownload(BaseModel):
    download_bytes: int
    reuse_bytes: int
    matches: int


class RuntimeEstimate(BaseModel):
    system_python: bool
    full: RuntimeDownload
    minimal: RuntimeDownload


class ComputerSSHProbeResponse(BaseModel):
    """What a probe found on the machine, for the user to confirm before adding it."""

    host_key: str = Field(
        description="The machine's host key as an OpenSSH line, pinned on create"
    )
    fingerprint: str = Field(description="SHA256 fingerprint of the host key")
    os: str
    arch: str
    runtime_profiles: bool = False
    runtime_estimate: RuntimeEstimate | None = None
    distro: str
    home: str
    shell: str
    is_root: bool
    has_sudo: bool = Field(
        description="Whether the account may sudo without a password"
    )
    disk_free_bytes: Optional[int] = None
    model: str = Field("", description="A Mac's model name; empty elsewhere")
    cpu: str = Field(
        "", description="The processor as the system names it; empty when not read"
    )
    cores: Optional[int] = None
    memory_bytes: Optional[int] = None
    supported: bool = Field(description="Whether a computer can run on the machine")
    problems: List[str] = Field(
        default_factory=list,
        description="Why it cannot, or what will not work, one sentence each",
    )
    hostname: str = Field("", description="The machine's own name for itself")
    helper: bool = Field(
        False,
        description=f"{get_product().name}'s helper answers for the machine rather than an sshd",
    )
    claude_code_blocked: bool = Field(
        False,
        description="Whether an organization's managed Claude Code settings on the machine keep Claude Code from running there",
    )
    suggested_root_dir: str = Field(
        description=(
            "The folder a computer created without root_dir would work in: "
            "~/langalpha in the login's home, or the next free ~/langalpha-N "
            "when another of the caller's computers already uses it, or a "
            "computer the caller does not have (another account's, or another "
            "server's) marked it on the machine"
        ),
    )


class ComputerSSHPairingResponse(BaseModel):
    """A pairing: the command that adds a machine by being run on it."""

    token: str = Field(
        description="Names the pairing in the routes below; also in the command"
    )
    command: str = Field(
        description="One line to run on the machine as the account the agent will use"
    )
    linux_helper_command: str | None = None
    cli_command: str | None = Field(
        None,
        description=(
            "The same install as linux_helper_command through the CLI on npm, "
            "for a machine with Node.js"
        ),
    )
    windows_command: str | None = Field(
        None,
        description=(
            "One line for PowerShell on a Windows PC: it runs the "
            "helper in a Linux environment there and keeps it running"
        ),
    )
    windows_fix_link: str | None = Field(
        None,
        description=(
            "Opens the program windows_command leaves on a PC, which checks its "
            "connection and puts it right; it does nothing on any other machine"
        ),
    )
    linux_helper_pairing_code: str | None = None
    script_url: str = Field(
        description="The script the command runs, for reading first"
    )
    expires_at: datetime
    local_only: bool = Field(
        False,
        description=(
            "The command reaches this server only from the machine running it, "
            "so it can add that machine and no other"
        ),
    )


class ComputerSSHPairingMachine(BaseModel):
    """What the machine said about itself when the command ran."""

    username: str
    hostname: str
    os: str = Field("", description="uname -s: Linux or Darwin")
    addresses: List[str] = Field(
        description="Where it may be reached, the one it reported from first"
    )


class ComputerSSHPairingTarget(BaseModel):
    """The address and account that logged in."""

    host: str
    port: int
    username: str
    tunnel_id: Optional[str] = Field(
        None,
        description=(
            "Set when the machine was reached through its tunnel; a create "
            "passes it on, and host is then only the machine's name"
        ),
    )


class ComputerSSHPairingError(BaseModel):
    code: str = Field(
        description=(
            "unreachable, refused (the machine's tunnel is up but its SSH "
            "server turned the connection away), timeout, auth_failed, "
            "key_line_refused (the machine's SSH server turned away the "
            "line for our key), key_type_refused (it takes none of our key "
            "types), "
            "host_key_mismatch (something else answered there), "
            "private_address, not_connected (the "
            "machine's tunnel did not come up), gateway_unreachable (the "
            "tunnel gateway did not answer), no_host_key (the machine named "
            "no SSH host keys, so it was not dialed) or script_failed (the "
            "command stopped on the machine; the message is what it printed)"
        )
    )
    message: str = Field(description="A sentence the client may show as is")


class ComputerSSHPairingStatus(BaseModel):
    """Where a pairing stands, for the dialog that polls it."""

    status: Literal["waiting", "checking", "tunneling", "ready", "failed"] = Field(
        description=(
            "waiting for the command to run; checking while the server dials "
            "the machine; tunneling while the machine, which could not be "
            "dialed, sets up a tunnel and is reached through it; ready with "
            "target and probe; failed with error"
        )
    )
    expires_at: datetime
    machine: Optional[ComputerSSHPairingMachine] = None
    target: Optional[ComputerSSHPairingTarget] = None
    probe: Optional[ComputerSSHProbeResponse] = Field(
        None, description="As POST /ssh/probe answers, for the machine that logged in"
    )
    error: Optional[ComputerSSHPairingError] = None


# A form field the pairing script posts is cut to this, so what a pairing
# keeps of one stays small. The route caps the whole body before parsing it.
_MAX_FORM_FIELD = 16384


class _ScriptForm(BaseModel):
    """A form the pairing script posts, every field text and none refused.

    The script prints the answer's body, so a field of the wrong shape or
    length is cut to text here and judged where it is read: a JSON 422 would
    reach the machine's terminal as noise.
    """

    @field_validator("*", mode="before")
    @classmethod
    def _as_text(cls, value: Any) -> str:
        return str(value)[:_MAX_FORM_FIELD]


class ComputerSSHPairingReport(_ScriptForm):
    """What the script reports of the machine it runs on, all of it unchecked."""

    user: str = ""
    os: str = ""
    hostname: str = ""
    host_keys: str = ""
    ports: str = ""
    addresses: str = ""
    can_tunnel: str = ""
    # "1" from a machine with no SSH server to dial, such as one LangAlpha's
    # helper answers for: it is reached through a tunnel or not at all.
    tunnel_only: str = ""
    gateway_wss: str = ""
    tunnel_id: str = ""
    # The run of the command that sent this, a report or a stop.
    run: str = ""
    # "older" once the run put the older form of the key's line in place of
    # the current one, as it does when the answer asks it to.
    key_line: str = ""
    # Sent with only the run beside it, and set even when empty: the script
    # stopping, and why.
    failed: Optional[str] = None


class ComputerSSHTunnelRequest(_ScriptForm):
    """The script's ask for a tunnel: the public half of the key it made."""

    public_key: str = ""
    hostname: str = ""


# A check's name and failure kind are fixed words; one a helper sends past
# this is cut, never refused, so its other checks still count.
_CHECK_WORD_MAX = 64


class ComputerSSHCheck(BaseModel):
    """One of a helper's checks, as its report and its diagnostics carry it:
    a fixed name, and a fixed failure kind when not ok, never free text."""

    name: str = Field(description="A fixed check name, as dns_gateway or tcp_gateway")
    ok: bool
    failure: Optional[str] = Field(None, description="A fixed failure kind when not ok")

    @field_validator("name", "failure")
    @classmethod
    def _cut(cls, value: Optional[str]) -> Optional[str]:
        return value[:_CHECK_WORD_MAX] if value is not None else None


class HelperReport(BaseModel):
    """The body of a helper's signed failure report (``helper/contract/report``).
    Fields a newer helper adds are dropped."""

    version: Optional[str] = None
    os: Optional[str] = None
    failing_since: Optional[datetime] = None
    attempts: Optional[int] = None
    last_error: Optional[str] = None
    checks: List[ComputerSSHCheck] = Field(default_factory=list, max_length=32)


class ComputerSSHHealthDetail(BaseModel):
    """What came with a machine's health: a hello's and its state's fields
    while connected, an announcement's cause, or a signed report's body."""

    last_run: Optional[str] = Field(
        None, description="How the helper's previous run ended: clean, unclean, lost (the machine went down under it) or first"
    )
    last_run_detail: Optional[str] = Field(None, description="Its panic message, when there was one")
    wsl: Optional[bool] = None
    arch: Optional[str] = None
    transport: Optional[str] = None
    attempts: Optional[int] = None
    last_error: Optional[str] = None
    cause: Optional[str] = Field(
        None, description="As the helper announced it: system sleep, shutdown, stopped, update or uninstall"
    )
    version: Optional[str] = None
    os: Optional[str] = None
    failing_since: Optional[datetime] = None
    checks: Optional[List[ComputerSSHCheck]] = None


class ComputerSSHHealth(BaseModel):
    """What a tunneled machine's helper last said of itself, or that it has
    said nothing for a while, for the sentence its owner is shown."""

    reason: Health = Field(
        description=(
            "connected (its helper said hello on the live tunnel), asleep, shut_down, "
            "stopped (the helper was stopped, by its owner or a Mac's shutdown), "
            "updating, removed (the helper was uninstalled), blocked (its signed "
            "report shows the gateway unreachable), failing (its report shows "
            "another failure), or silent (down 15 minutes with no word from it)"
        )
    )
    since: Optional[datetime] = Field(
        None, description="Since when the reason holds; for silent, when the tunnel was last up"
    )
    detail: ComputerSSHHealthDetail = Field(default_factory=ComputerSSHHealthDetail)
    helper_version: Optional[str] = None
    crashes_24h: int = Field(
        0, description="Runs of the helper that followed an unclean end in the last 24 hours"
    )
    drops_24h: int = Field(
        0, description="Times its network lost the connection in the last 24 hours, up to 50"
    )
    slow: bool = Field(
        False, description="Whether it answered too late to be used in the last 15 minutes"
    )
    reported_at: Optional[datetime] = Field(
        None, description="When the machine last sent a signed failure report"
    )


class ComputerSSHAutomaticStart(BaseModel):
    automatic_start: Optional[bool] = Field(
        None,
        description=(
            "On a Windows PC, whether Windows keeps the computer's Linux "
            "environment running by itself; null when the PC did not say, and on "
            "any other machine"
        ),
    )


class ComputerSSHInstallation(RuntimeHealth):
    """What a check of the machine found, with ``ComputerSSHAutomaticStart``'s answer."""

    automatic_start: bool | None


class ComputerSSHRuntimeNote(BaseModel):
    """A Python update the machine could not take, so the computer runs on
    the environment it had."""

    # A string, so a kind only a newer build knows, rolled back past, reads as other.
    kind: str = Field(
        description=(
            "packages (some the user added could not move along), space (too "
            "little free on the disk), network, locked, blocked (each worded "
            "in reason), or other, as one not known here reads"
        )
    )
    packages: List[str] = Field(default_factory=list, description="With packages: which")
    reason: str = Field("", description="What stood in the way, as far as known")
    at: datetime = Field(
        description="When it was last tried; a start tries again once a day has passed"
    )


class ComputerSSHInfo(BaseModel):
    """Where an ssh computer's machine is, as its owner entered it."""

    host: str
    port: int
    username: str
    runtime_profile: Literal["full", "minimal"] | None = None
    runtime_upgrade: Literal["preparing", "waiting", "switching", "restarting", "failed"] | None = None
    runtime_options: list[RuntimeOption] = Field(default_factory=list)
    reuse_dependencies: bool = False
    fingerprint: Optional[str] = Field(
        None, description="SHA256 fingerprint of the pinned host key"
    )
    tunnel: bool = Field(
        False,
        description=(
            "The machine connects out through a tunnel rather than being "
            "dialed; host is then only its name"
        ),
    )
    tunnel_connected: Optional[bool] = Field(
        None,
        description="Whether the tunnel is up now; null when there is none or it is not known",
    )
    gateway_port: Optional[int] = Field(
        None,
        description=(
            "The port the machine connects out to, the connection server's; null "
            "on a machine reached directly, or where the deployment does not say"
        ),
    )
    paired_elsewhere: bool = Field(
        False,
        description=(
            "The tunnel is down because its machine paired again, as with another "
            f"{get_product().name} account or server, and let it go; reconnecting the machine "
            "brings it back"
        ),
    )
    health: Optional[ComputerSSHHealth] = Field(
        None,
        description="Why the tunnel is up or down, as its helper last said; null when not known",
    )
    keep_awake: Optional[bool] = Field(
        None,
        description=(
            "Whether the machine is kept awake while plugged in, so the agent can reach it; "
            "null on a machine reached directly, or until its owner chose"
        ),
    )
    helper_outdated: bool = Field(
        False,
        description=(
            "Its helper is connected but too old to say why it goes away, keep the "
            "machine awake or run diagnostics; updating the app on the machine brings "
            "those (on a Mac, the desktop app)"
        ),
    )
    helper_install: Optional[Literal["standalone", "package"]] = Field(
        None,
        description=(
            "How a Linux machine's helper was installed: by the standalone installer "
            "or as an APT package; null elsewhere, and until it was looked at"
        ),
    )
    helper_auto_update: Optional[bool] = Field(
        None,
        description=(
            "Whether a standalone helper is updated by this server on its own; null for "
            "any other, which its app or package manager updates"
        ),
    )
    helper_newer: Optional[str] = Field(
        None,
        description="The Linux helper version this server has, when newer than the machine's",
    )
    helper_update_failed: bool = Field(
        False,
        description=(
            "The last update of a standalone helper did not work, so it stays on the "
            "version before; tried again once a day"
        ),
    )
    helper: bool = Field(
        False,
        description=(
            f"{get_product().name}'s helper answers for the machine rather than an sshd, "
            "as on a Mac under remote control; our key is then in the helper's "
            "own folder, never in ~/.ssh/authorized_keys"
        ),
    )
    os: Optional[str] = Field(
        None,
        description="The machine's system as uname -s names it; null on a computer added before it was kept",
    )
    model: Optional[str] = Field(
        None,
        description='A Mac\'s model name, as System Information gives it ("MacBook Pro"); null elsewhere',
    )
    distro: Optional[str] = Field(
        None,
        description='The system and its version ("macOS 15.4", "Ubuntu 24.04 LTS", "Windows (Ubuntu 24.04 LTS)" in WSL)',
    )
    arch: Optional[str] = Field(
        None, description="The processor architecture, as uname -m names it"
    )
    cpu: Optional[str] = Field(None, description="The processor as the system names it")
    cores: Optional[int] = None
    memory_bytes: Optional[int] = None
    limits: Optional[ComputerLimits] = Field(
        None,
        description=(
            "The most of the machine the agent may use, as its owner chose; "
            "null where the machine cannot be limited"
        ),
    )
    runtime_note: Optional[ComputerSSHRuntimeNote] = Field(
        None, description="A Python update that did not install; null when there is none"
    )
    key_line_note: Optional[str] = Field(
        None,
        description=(
            "What the owner should know of our key's line on the machine, as "
            "a sentence: that it cannot carry a restriction this deployment "
            "asks of it; null when there is nothing to say"
        ),
    )


class ComputerSSHKeepAwakeRequest(BaseModel):
    keep_awake: bool = Field(
        description=(
            "Whether the machine is kept awake while plugged in, so the agent can reach it; "
            "a machine's choice, shared by every computer on it, and sent to its helper at once"
        )
    )


class ComputerSSHHelperUpdatesRequest(BaseModel):
    auto_update: bool = Field(
        description=(
            "Whether this server updates the machine's standalone Linux helper on its "
            "own; a machine's choice, shared by every computer on it"
        )
    )


class ComputerSSHDiagnosticsRequest(BaseModel):
    """What the owner asks the machine's helper for."""

    logs: bool = Field(
        False,
        description=(
            "Also its last log lines, which name the machine's user, host name, folders "
            "and addresses; never the agent's commands or files"
        ),
    )


class ComputerSSHDiagnosticsAsked(BaseModel):
    id: str = Field(description="The ask's id, which the diagnostics it brings back carry")


class ComputerSSHDiagnostics(BaseModel):
    """The diagnostics a machine's helper last sent back."""

    id: Optional[str] = Field(None, description="The id of the ask it answered")
    collected_at: datetime
    checks: List[ComputerSSHCheck] = Field(default_factory=list)
    log_tail: Optional[List[str]] = Field(
        None, description="Its last log lines; null unless the ask included them"
    )
