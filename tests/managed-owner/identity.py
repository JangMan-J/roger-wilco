"""Read the same process birth time as the product, independently of its report."""
import ctypes as c
import sys
from pathlib import Path


def identity(pid):
    if sys.platform == "win32":
        kernel = c.WinDLL("kernel32", use_last_error=True)
        kernel.OpenProcess.restype = c.c_void_p
        process = c.c_void_p(kernel.OpenProcess(0x100000 | 0x1000, False, pid))
        if not process:
            return None
        try:
            times = [c.c_uint64() for _ in range(4)]
            if not kernel.GetProcessTimes(process, *(c.byref(t) for t in times)):
                raise c.WinError(c.get_last_error())
            if kernel.WaitForSingleObject(process, 0) != 258:
                return None
            return dict(pid=pid, start_ticks=times[0].value, pgid=None)
        finally:
            kernel.CloseHandle(process)
    if sys.platform == "darwin":
        # PROC_PIDTBSDINFO: 30 32-bit words then timeval seconds/microseconds.
        info = (c.c_uint32 * 34)()
        n = c.CDLL("/usr/lib/libproc.dylib").proc_pidinfo(pid, 3, c.c_uint64(0), c.byref(info), c.sizeof(info))
        if n != c.sizeof(info) or info[1] == 5 or info[3] != pid:
            return None
        sec, usec = (c.c_uint64 * 2).from_buffer(info, 120)
        return dict(pid=pid, start_ticks=sec * 1_000_000 + usec, ppid=info[4], pgid=info[25])
    try:
        fields = Path(f"/proc/{pid}/stat").read_text().rsplit(")", 1)[1].split()
    except (FileNotFoundError, ProcessLookupError):
        return None
    if fields[0] == "Z":
        return None
    return dict(pid=pid, start_ticks=int(fields[19]), ppid=int(fields[1]), pgid=int(fields[2]))


def alive(ident):
    now = identity(ident["pid"])
    return now is not None and now["start_ticks"] == ident["start_ticks"]
