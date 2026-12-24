"""Names chartkit shares with the server: the job env it reads.

Plain constants with no imports, so the server reads them without loading chartkit's
pandas modules, and both sides of the boundary spell each name once.
"""

#: File a job's published layers are appended to, one JSON line each; read when the job ends.
CHART_FILE_ENV = "LANGALPHA_CHART_FILE"
#: The kind of a layer among a job's outbox records. A line naming no kind is read as one, which is
#: how ``Chart.publish`` writes it, so a server from before kinds reads it too.
OUTBOX_KIND = "chart_layer"
#: Folder snapshots are saved in when the call names no path.
SNAPSHOT_DIR_ENV = "LANGALPHA_CHART_SNAPSHOT_DIR"
#: The user's charts on screen when they sent the turn's messages, a JSON list.
CHART_VIEWS_ENV = "LANGALPHA_CHART_VIEWS"

#: Each name above as a server of this release or an earlier one sets it, read after the name
#: itself, which a server of a later release sets.
PREVIOUS_NAMES = {
    CHART_FILE_ENV: "PTC_CHART_FILE",
    SNAPSHOT_DIR_ENV: "PTC_CHART_SNAPSHOT_DIR",
    CHART_VIEWS_ENV: "PTC_CHART_VIEWS",
}
