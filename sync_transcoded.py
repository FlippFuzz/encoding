"""Automated parallel synchronization tool for remote video transcoding.

Manages bidirectional synchronization of media files between local storage and
remote transcoding worker VMs using Fabric (SSH/SFTP) and WinSCP.
"""

from __future__ import annotations

import glob
import logging
import math
import os
import shutil
import subprocess
import sys
import uuid
from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import yaml
from fabric import Config, Connection
from paramiko import AutoAddPolicy

# Remote Linux directory structure on worker VMs
REMOTE_INPUT = "/home/ubuntu/transcode/02_transcode_queue"
REMOTE_OUTPUT = "/home/ubuntu/transcode/04_transcode_finished"
REMOTE_STAGING_IN = "/home/ubuntu/transcode/01_upload_staging"
REMOTE_STAGING_OUT = "/home/ubuntu/transcode/03_transcode_staging"

# Video extensions to scan for
VIDEO_EXTENSIONS = (".mp4", ".mkv", ".avi", ".mov", ".m4v", ".mpg")

# Configure logging to standard output
logging.basicConfig(level=logging.INFO, format="%(asctime)s - %(levelname)s - %(message)s")
logging.getLogger("paramiko").setLevel(logging.WARNING)


@dataclass
class VMStatus:
    """Snapshot of a remote VM state and queued files.

    Attributes:
        vm: Configuration dictionary for the VM.
        queued_files: Files waiting in the transcode input queue.
        staging_out_files: Files currently being transcoded in staging.
        completed_files: Finished transcode files ready for download.
        staging_in_files: In-flight or interrupted upload files.
        free_space_gb: Available disk space in gigabytes on the root filesystem.
    """

    vm: dict[str, Any]
    queued_files: list[str]
    staging_out_files: list[str]
    completed_files: list[str]
    staging_in_files: list[str]
    free_space_gb: int


def cleanup_stale_winscp_logs(log_dir: str | Path | None = None) -> None:
    """Purge orphaned or leftover WinSCP log files from previous sessions.

    Args:
        log_dir: Directory containing WinSCP log files. Defaults to the script directory.
    """
    target_dir = Path(__file__).parent if log_dir is None else Path(log_dir)
    for log_file in target_dir.glob("winscp_*.log"):
        try:
            log_file.unlink(missing_ok=True)
        except OSError:
            pass


def get_file_stem(filename: str) -> str:
    """Extract clean lowercase stem name from a video filename, stripping .filepart and extensions.

    Args:
        filename: Name of the file (e.g. 'videoA.mkv.filepart', 'videoA.mkv', or a path).

    Returns:
        Normalized lowercase stem string (e.g. 'videoa').
    """
    clean_name = os.path.basename(filename)
    if clean_name.lower().endswith(".filepart"):
        clean_name = clean_name[:-9]
    return os.path.splitext(clean_name)[0].lower()


def load_config(config_path: str = "config_transcode.yaml") -> dict[str, Any]:
    """Load and validate the YAML configuration file.

    Args:
        config_path: Path to the YAML configuration file.

    Returns:
        Loaded configuration dictionary.

    Raises:
        FileNotFoundError: If the configuration file cannot be found.
        ValueError: If mandatory configuration keys are missing.
    """
    resolved_path = Path(__file__).parent / config_path if not os.path.isabs(config_path) else Path(config_path)

    if not resolved_path.is_file():
        msg = f"Configuration file not found at: {resolved_path}"
        raise FileNotFoundError(msg)

    with open(resolved_path, encoding="utf-8") as f:
        config = yaml.safe_load(f)

    if not isinstance(config, dict):
        msg = "Configuration file root must be a YAML mapping."
        raise ValueError(msg)

    local_cfg = config.get("local", {})
    if not local_cfg.get("input_dir") or not local_cfg.get("output_dir"):
        msg = "Missing required keys: 'local.input_dir' and 'local.output_dir' must be set."
        raise ValueError(msg)

    if "vms" not in config or not isinstance(config["vms"], list) or not config["vms"]:
        msg = "Missing or empty 'vms' list in configuration."
        raise ValueError(msg)

    return config


def get_connection(vm: dict[str, Any]) -> Connection:
    """Establish a Fabric SSH connection to a worker VM.

    Args:
        vm: Dictionary containing VM connection parameters.

    Returns:
        Configured Fabric Connection instance.
    """
    config = Config()
    config.missing_host_key_policy = AutoAddPolicy()

    return Connection(
        host=vm["ip"],
        user=vm["user"],
        connect_kwargs={"key_filename": vm["key"]},
        connect_timeout=10,
        config=config,
    )


def get_vm_free_space_gb(conn: Connection, vm_name: str) -> int:
    """Query available disk space in gigabytes on the VM root partition.

    Args:
        conn: Active Fabric SSH connection.
        vm_name: Display name of the VM for logging.

    Returns:
        Available space in gigabytes, or 0 if query fails.
    """
    try:
        result = conn.run("df -BG --output=avail /", hide=True, warn=True)
        if not result.ok:
            return 0
        output = result.stdout
    except Exception as exc:
        logging.warning(f"[{vm_name}] Space check failed: {exc}")
        return 0

    for line in output.splitlines():
        clean = "".join(c for c in line.strip() if c.isdigit())
        if clean:
            return int(clean)
    return 0


def list_remote_files(sftp: Any, directory: str) -> list[str]:
    """List non-hidden files in a remote directory via SFTP.

    Args:
        sftp: Active SFTP client.
        directory: Remote directory path to inspect.

    Returns:
        List of filenames found, or an empty list if directory is empty or missing.
    """
    try:
        return [f for f in sftp.listdir(directory) if not f.startswith(".")]
    except OSError:
        return []


def query_single_vm_status(vm: dict[str, Any]) -> VMStatus:
    """Query file queues and available disk space for a single VM.

    Args:
        vm: Configuration dictionary for the VM.

    Returns:
        A VMStatus instance populated with current remote status.
    """
    vm_name = vm["name"]
    queued_files: list[str] = []
    staging_out_files: list[str] = []
    completed_files: list[str] = []
    staging_in_files: list[str] = []
    free_space_gb = 0

    try:
        with get_connection(vm) as conn:
            sftp = conn.sftp()
            queued_files = list_remote_files(sftp, REMOTE_INPUT)
            staging_out_files = list_remote_files(sftp, REMOTE_STAGING_OUT)
            completed_files = list_remote_files(sftp, REMOTE_OUTPUT)
            staging_in_files = list_remote_files(sftp, REMOTE_STAGING_IN)
            free_space_gb = get_vm_free_space_gb(conn, vm_name)

        logging.info(
            f"[{vm_name}] Status: {len(queued_files)} queued, {len(staging_out_files)} transcoding, "
            f"{len(completed_files)} finished, {len(staging_in_files)} staging/partial, {free_space_gb} GB free."
        )
    except Exception as exc:
        logging.error(f"[{vm_name}] Failed to fetch remote status: {exc}")

    return VMStatus(
        vm=vm,
        queued_files=queued_files,
        staging_out_files=staging_out_files,
        completed_files=completed_files,
        staging_in_files=staging_in_files,
        free_space_gb=free_space_gb,
    )


def run_winscp_command(vm: dict[str, Any], command_str: str, winscp_path: str) -> bool:
    """Execute a batch transfer command via WinSCP.

    Args:
        vm: Dictionary containing VM details and credentials.
        command_str: WinSCP batch command to execute (e.g. put or get).
        winscp_path: Absolute path to the winscp.com executable.

    Returns:
        True if WinSCP completed successfully, False otherwise.
    """
    vm_name = vm["name"]
    winscp_engine = winscp_path.replace(".com", ".exe")
    if not os.path.exists(winscp_engine):
        logging.error(f"[{vm_name}] winscp.exe not found at {os.path.dirname(winscp_path)}")
        return False

    key_path = vm.get("key_ppk")
    if not key_path:
        logging.error(f"[{vm_name}] 'key_ppk' is required for WinSCP transfers.")
        return False

    resolved_key = os.path.abspath(os.path.expanduser(str(key_path)))
    if not os.path.exists(resolved_key):
        logging.error(f"[{vm_name}] Private key (.ppk) not found: {resolved_key}")
        return False

    connection_url = f"sftp://{vm['user']}@{vm['ip']}/"
    task_id = uuid.uuid4().hex[:8]
    log_path = os.path.join(os.path.dirname(__file__), f"winscp_{vm_name}_{task_id}.log")

    winscp_cmd = [
        winscp_path,
        "/ini=nul",
        "/rawconfig",
        "Interface\\FlushConsole=1",
    ]

    try:
        with open(log_path, "w", encoding="utf-8") as log_file:
            with subprocess.Popen(
                winscp_cmd,
                stdin=subprocess.PIPE,
                stdout=log_file,
                stderr=subprocess.STDOUT,
                bufsize=0,
            ) as proc:
                if proc.stdin:
                    commands = [
                        f'open {connection_url} -privatekey="{resolved_key}" -hostkey=*',
                        "option batch abort",
                        "option confirm off",
                        command_str,
                        "exit",
                        "",
                    ]
                    proc.stdin.write(("\n".join(commands) + "\n").encode("utf-8"))
                    proc.stdin.flush()
                    proc.stdin.close()

                proc.wait()
                if proc.returncode != 0:
                    logging.error(f"[{vm_name}] WinSCP failed (Exit code {proc.returncode}). See {log_path}")
                    return False

        if os.path.exists(log_path):
            os.remove(log_path)
        return True
    except Exception as exc:
        logging.error(f"[{vm_name}] WinSCP execution error: {exc}")
        return False


def download_completed_file(
    vm: dict[str, Any],
    filename: str,
    local_input_dir: str,
    local_output_dir: str,
    winscp_path: str,
) -> bool:
    """Download a completed video from a remote VM or relocate local original if unoptimized.

    Args:
        vm: Configuration dictionary for the VM.
        filename: Name of the transcoded file on the remote VM.
        local_input_dir: Local path containing raw input videos.
        local_output_dir: Local destination path for finished videos.
        winscp_path: Absolute path to the winscp.com executable.

    Returns:
        True if the file was downloaded or relocated successfully, False otherwise.
    """
    vm_name = vm["name"]
    remote_path = f"{REMOTE_OUTPUT}/{filename}"
    local_path = os.path.join(local_output_dir, filename)

    try:
        with get_connection(vm) as conn:
            sftp = conn.sftp()
            remote_size = sftp.stat(remote_path).st_size

            # Locate corresponding local original raw video
            base_stem = get_file_stem(filename)
            local_original: str | None = None
            for ext in VIDEO_EXTENSIONS:
                candidate = os.path.join(local_input_dir, base_stem + ext)
                if os.path.exists(candidate):
                    local_original = candidate
                    break

            # If transcode is not smaller than original, skip download and keep original
            if local_original and remote_size >= os.path.getsize(local_original):
                logging.info(
                    f"[{vm_name}] '{filename}' not smaller than original. Relocating local original to output..."
                )
                shutil.move(local_original, local_path)
                sftp.remove(remote_path)
                return True

            local_size = os.path.getsize(local_path) if os.path.exists(local_path) else 0
            if local_size > remote_size:
                logging.warning(f"[{vm_name}] Local file larger than remote. Overwriting '{filename}'.")
                os.remove(local_path)
                local_size = 0

            if local_size < remote_size:
                logging.info(f"[{vm_name}] Downloading '{filename}'...")
                winscp_local_path = os.path.abspath(local_path)
                cmd = f'get -resume "{remote_path}" "{winscp_local_path}"'
                if not run_winscp_command(vm, cmd, winscp_path):
                    return False

            # Verify downloaded size
            actual_size = os.path.getsize(local_path) if os.path.exists(local_path) else 0
            if actual_size != remote_size:
                logging.error(f"[{vm_name}] Size mismatch for '{filename}': Remote={remote_size}, Local={actual_size}")
                return False

            logging.info(f"[{vm_name}] Download verified: '{filename}'. Cleaning up remote copy...")
            sftp.remove(remote_path)

            if local_original and os.path.exists(local_original):
                logging.info(f"[{vm_name}] Deleting original raw file: {local_original}")
                os.remove(local_original)

            return True
    except Exception as exc:
        logging.error(f"[{vm_name}] Error downloading '{filename}': {exc}")
        return False


def upload_input_file(
    vm: dict[str, Any],
    local_path: str,
    winscp_path: str,
) -> bool:
    """Upload a raw video file to staging and atomically move it to the queue.

    Args:
        vm: Configuration dictionary for the VM.
        local_path: Local path of the video file to upload.
        winscp_path: Absolute path to the winscp.com executable.

    Returns:
        True if the file was uploaded and enqueued successfully, False otherwise.
    """
    vm_name = vm["name"]
    filename = os.path.basename(local_path)
    remote_staging_path = f"{REMOTE_STAGING_IN}/{filename}"
    remote_filepart_path = f"{remote_staging_path}.filepart"
    remote_input_path = f"{REMOTE_INPUT}/{filename}"

    logging.info(f"[{vm_name}] Starting upload for '{filename}'...")

    try:
        with get_connection(vm) as conn:
            sftp = conn.sftp()

            # Check existing file or .filepart size for resumption
            remote_size = 0
            partial_target = remote_staging_path
            try:
                remote_size = sftp.stat(remote_staging_path).st_size
            except OSError:
                try:
                    remote_size = sftp.stat(remote_filepart_path).st_size
                    partial_target = remote_filepart_path
                except OSError:
                    pass

            local_size = os.path.getsize(local_path)
            if remote_size > local_size:
                logging.warning(f"[{vm_name}] Staging file larger than local. Overwriting '{filename}'.")
                try:
                    sftp.remove(partial_target)
                except OSError:
                    pass
                remote_size = 0

            if remote_size < local_size:
                winscp_local_path = os.path.abspath(local_path)
                cmd = f'put -resume "{winscp_local_path}" "{remote_staging_path}"'
                if not run_winscp_command(vm, cmd, winscp_path):
                    return False

            # Verify uploaded size
            remote_stat = sftp.stat(remote_staging_path)
            if remote_stat.st_size != local_size:
                logging.error(
                    f"[{vm_name}] Size mismatch for '{filename}': Local={local_size}, Remote={remote_stat.st_size}"
                )
                return False

            logging.info(f"[{vm_name}] Upload verified. Moving '{filename}' to transcode queue...")
            mv_res = conn.run(f'mv "{remote_staging_path}" "{remote_input_path}"', hide=True, warn=True)
            if mv_res.ok:
                logging.info(f"[{vm_name}] Successfully enqueued '{filename}'.")
                return True

            logging.error(f"[{vm_name}] Failed to enqueue file: {mv_res.stderr}")
            return False
    except Exception as exc:
        logging.error(f"[{vm_name}] Error uploading '{filename}': {exc}")
        return False


def main() -> None:
    """Execute the main parallel synchronization routine."""
    # Clean up any leftover WinSCP logs from previous runs
    cleanup_stale_winscp_logs()

    config = load_config("config_transcode.yaml")

    local_cfg = config["local"]
    local_input_dir = local_cfg["input_dir"]
    local_output_dir = local_cfg["output_dir"]

    settings_cfg = config.get("settings", {})
    min_space_gb = int(settings_cfg.get("min_vm_free_space_gb", 15))
    max_workers = int(settings_cfg.get("max_concurrent_workers", 8))

    default_winscp = os.path.abspath(os.path.join(os.path.dirname(__file__), "winscp.com"))
    winscp_path = local_cfg.get("winscp_path") or default_winscp

    vms = config["vms"]
    vm_order_map = {vm["ip"]: idx for idx, vm in enumerate(vms)}

    os.makedirs(local_output_dir, exist_ok=True)

    logging.info("--- Phase 1: Parallel VM Status Discovery ---")
    vm_statuses: list[VMStatus] = []
    with ThreadPoolExecutor(max_workers=len(vms)) as executor:
        futures = [executor.submit(query_single_vm_status, vm) for vm in vms]
        for future in as_completed(futures):
            vm_statuses.append(future.result())

    # Sort discovered statuses by original config order
    vm_statuses.sort(key=lambda s: vm_order_map[s.vm["ip"]])

    # Map VM status attributes for planning
    active_remotes: set[str] = set()
    staged_map: dict[str, set[str]] = {}
    vm_loads: dict[str, int] = {}
    download_tasks: list[tuple[dict[str, Any], str]] = []
    vm_space_map: dict[str, int] = {}

    for status in vm_statuses:
        ip = status.vm["ip"]
        staged_map[ip] = set()
        vm_loads[ip] = len(status.queued_files) + len(status.staging_out_files)
        vm_space_map[ip] = status.free_space_gb

        for f in status.queued_files + status.staging_out_files + status.completed_files:
            active_remotes.add(get_file_stem(f))

        for f in status.staging_in_files:
            staged_map[ip].add(get_file_stem(f))

        for f in status.completed_files:
            download_tasks.append((status.vm, f))

    logging.info("--- Phase 2: Scanning Local Files & Balancing Uploads ---")
    local_candidates = [
        f
        for f in glob.glob(os.path.join(local_input_dir, "*"))
        if os.path.isfile(f) and f.lower().endswith(VIDEO_EXTENSIONS)
    ]

    files_to_upload = [f for f in local_candidates if get_file_stem(os.path.basename(f)) not in active_remotes]

    # Load balance and assign upload tasks across VMs
    upload_tasks: list[tuple[dict[str, Any], str]] = []
    unassigned_files: list[str] = []

    for file_path in files_to_upload:
        stem = get_file_stem(os.path.basename(file_path))
        resumed = False

        # Resume partially uploaded files on the VM where staging began
        for status in vm_statuses:
            vm_ip = status.vm["ip"]
            if stem in staged_map[vm_ip]:
                upload_tasks.append((status.vm, file_path))
                vm_loads[vm_ip] += 1
                resumed = True
                logging.info(f"Resuming upload of '{os.path.basename(file_path)}' on {status.vm['name']}.")
                break

        if not resumed:
            unassigned_files.append(file_path)

    # Assign remaining files based on: 1) lowest active load, 2) order in config file
    for file_path in unassigned_files:
        file_size_gb = os.path.getsize(file_path) / (1024**3)
        required_space = max(min_space_gb, math.ceil(file_size_gb * 3))

        sorted_vms = sorted(
            vm_statuses,
            key=lambda s: (vm_loads[s.vm["ip"]], vm_order_map[s.vm["ip"]]),
        )
        assigned_vm = None

        for status in sorted_vms:
            ip = status.vm["ip"]
            if vm_space_map[ip] >= required_space:
                assigned_vm = status.vm
                upload_tasks.append((assigned_vm, file_path))
                vm_loads[ip] += 1
                vm_space_map[ip] -= math.ceil(file_size_gb * 2.5)
                logging.info(
                    f"Assigned '{os.path.basename(file_path)}' to {assigned_vm['name']} "
                    f"(Load: {vm_loads[ip]}, Est. Space Left: {vm_space_map[ip]} GB)."
                )
                break

        if not assigned_vm:
            logging.warning(
                f"Skipping '{os.path.basename(file_path)}'"
                f" - No VM has sufficient disk space ({required_space} GB needed)."
            )

    logging.info(f"--- Phase 3: Parallel Execution ({len(download_tasks)} downloads, {len(upload_tasks)} uploads) ---")

    if not download_tasks and not upload_tasks:
        logging.info("No active downloads or uploads required. Everything is up to date.")
        return

    # Execute downloads and uploads concurrently across all workers
    with ThreadPoolExecutor(max_workers=max_workers) as executor:
        task_futures = {}

        for vm, filename in download_tasks:
            future = executor.submit(
                download_completed_file,
                vm,
                filename,
                local_input_dir,
                local_output_dir,
                winscp_path,
            )
            task_futures[future] = f"Download '{filename}' from {vm['name']}"

        for vm, file_path in upload_tasks:
            future = executor.submit(
                upload_input_file,
                vm,
                file_path,
                winscp_path,
            )
            task_futures[future] = f"Upload '{os.path.basename(file_path)}' to {vm['name']}"

        for future in as_completed(task_futures):
            task_description = task_futures[future]
            try:
                success = future.result()
                status_label = "SUCCESS" if success else "FAILED"
                logging.info(f"[{status_label}] {task_description}")
            except Exception as exc:
                logging.error(f"[ERROR] {task_description} raised an unexpected exception: {exc}")

    logging.info("--- Parallel sync completed ---")


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        logging.info("Sync aborted by user.")
        sys.exit(0)
