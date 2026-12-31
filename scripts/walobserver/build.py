#!/usr/bin/env python3
"""Build an opt-in Go overlay from the pinned etcd WAL sources."""

import argparse
import hashlib
import json
from pathlib import Path
import shutil
import subprocess


VERSION = "v3.7.4"
SERVER = "go.etcd.io/etcd/server/v3"
PKG = "go.etcd.io/etcd/pkg/v3"
SOURCES = {
    "wal.go": (SERVER, "storage/wal/wal.go",
               "8a718abf8d04c858223f1ac62c3913cb6625b467595d3a487a86ecd8915e2efa"),
    "encoder.go": (SERVER, "storage/wal/encoder.go",
                   "2d1969c3eb3fdc8fded4a0e5ba69161ffed78c7bf552cbc345365d39c8e6d7e2"),
    "pagewriter.go": (PKG, "ioutil/pagewriter.go",
                      "c7aa84a8499ad1f6223d37a845e333cc6994ac9e722cc8e533141d3a2924353b"),
}


def edit(source, old, new):
    if source.count(old) != 1:
        raise ValueError(f"expected one occurrence of {old!r}")
    return source.replace(old, new)


def patch_wal(source):
    source = edit(source, "\tfp    *filePipeline\n", "\tfp    *filePipeline\n\tobservation *walObservation\n")
    source = edit(source, "func (w *WAL) SetUnsafeNoFsync() {\n", """func (w *WAL) SetUnsafeNoFsync() {
	w.mu.Lock()
	defer w.mu.Unlock()
""")
    source = edit(source, "func (w *WAL) cut() error {\n", """func (w *WAL) cut() error {
	if w.observation != nil {
		// The native cut truncates to the descriptor offset before syncing.
		// Include buffered frames in that offset for an observed cut.
		if err := w.flushObserved(); err != nil {
			return err
		}
		if err := w.observation.active.verifyName(w.dir); err != nil {
			return err
		}
	}
""")
    source = edit(source, "\tif err := w.tail().Truncate(off); err != nil {\n\t\treturn err\n\t}\n",
                  """	if err := w.tail().Truncate(off); err != nil {
		return err
	}
	if w.observation != nil {
		w.observation.active.sealed = true
	}
""")
    source = edit(source, "\tif err = w.saveCrc(prevCrc); err != nil {\n", """	if w.observation != nil {
		w.observation.detachEncoder()
		if err := w.attachObserved(filepath.Base(fpath), true); err != nil {
			return err
		}
	}
	if err = w.saveCrc(prevCrc); err != nil {
""")
    source = edit(source, "\tfpath := filepath.Join(w.dir, walName(w.seq()+1, w.enti+1))\n", """	fpath := filepath.Join(w.dir, walName(w.seq()+1, w.enti+1))
	if w.observation != nil {
		if w.seq()+1 == 0 || w.enti+1 == 0 {
			return errors.New("wal: observed rollover index overflow")
		}
		if _, err := os.Lstat(fpath); !errors.Is(err, os.ErrNotExist) {
			return fmt.Errorf("wal: unavailable observed rollover path %s: %v", fpath, err)
		}
	}
""")
    source = edit(source, "\tw.locks[len(w.locks)-1] = newTail\n", """	w.locks[len(w.locks)-1] = newTail
	if w.observation != nil {
		w.observation.detachEncoder()
		if err := w.observation.active.reopen(newTail.File); err != nil {
			return err
		}
	}
""")
    source = edit(source, "func (w *WAL) sync() error {\n\tif w.encoder != nil {", """func (w *WAL) sync() error {
	if w.observation != nil {
		if w.unsafeNoSync {
			return errors.New("wal: observed write requires fsync")
		}
		if err := w.flushObserved(); err != nil {
			return err
		}
	} else if w.encoder != nil {""")
    source = edit(source, "\twalFsyncSec.Observe(took.Seconds())\n\n\treturn err", """	walFsyncSec.Observe(took.Seconds())

	if err == nil && w.observation != nil {
		w.observation.active.synced = true
	}
	return err""")
    source = edit(source, "func (w *WAL) Sync() error {\n", """func (w *WAL) Sync() error {
	w.mu.Lock()
	defer w.mu.Unlock()
""")
    source = edit(source, "\n\t// short cut, do not call sync\n", """
	return w.save(st, ents)
}

func (w *WAL) save(st *raftpb.HardState, ents []*raftpb.Entry) error {
	// short cut, do not call sync
""")
    source = edit(source, "\tif raft.IsEmptyHardState(st) && len(ents) == 0 {\n", """	if raft.IsEmptyHardState(st) && len(ents) == 0 {
		if w.observation != nil {
			return w.sync()
		}
""")
    return edit(source, "\t\tif mustSync {", "\t\tif mustSync || w.observation != nil {")


def patch_encoder(source):
    source = edit(source, "\tuint64buf []byte\n", "\tuint64buf []byte\n\tobservation *observedSegment\n")
    return edit(source, "\treturn write(e.bw, e.uint64buf, data, lenField)", """	if e.observation != nil {
		return e.observeRecord(rec, data, lenField)
	}
	return write(e.bw, e.uint64buf, data, lenField)""")


def patch_pagewriter(source):
    return source + """
// WALObserverBufferedBytes reports bytes waiting for a backing write.
func (pw *PageWriter) WALObserverBufferedBytes() int {
	return pw.bufferedBytes
}

// WALObserverSwapWriter replaces the backing writer and returns the old writer.
// The caller must serialize this operation with use of the page writer.
func (pw *PageWriter) WALObserverSwapWriter(w io.Writer) io.Writer {
	old := pw.w
	pw.w = w
	return old
}
"""


def go(*args):
    return subprocess.check_output(["go", *args], text=True).strip()


def build(output):
    module_cache = Path(go("env", "GOMODCACHE"))
    module_roots = {}
    for name in (SERVER, PKG):
        module = json.loads(go("list", "-m", "-json", name))
        expected = module_cache / f"{name}@{VERSION}"
        if module.get("Version") != VERSION or "Replace" in module or Path(module["Dir"]) != expected:
            raise ValueError(f"expected unmodified module {name}@{VERSION} in GOMODCACHE")
        module_roots[name] = expected
    project_mod = Path(go("env", "GOMOD"))

    sources = {}
    for filename, (module, relative_path, expected_digest) in SOURCES.items():
        path = module_cache / f"{module}@{VERSION}" / relative_path
        contents = path.read_bytes()
        if hashlib.sha256(contents).hexdigest() != expected_digest:
            raise ValueError(f"unexpected source digest for {path}")
        sources[filename] = (path, contents.decode("utf-8"))

    patches = {"wal.go": patch_wal, "encoder.go": patch_encoder, "pagewriter.go": patch_pagewriter}
    generated = {filename: (path, patches[filename](source))
                 for filename, (path, source) in sources.items()}
    observer = Path(__file__).with_name("observed.go.txt").read_text(encoding="utf-8")
    generated["elastickv_observed.go"] = (sources["wal.go"][0].with_name("elastickv_observed.go"), observer)
    tests = Path(__file__).with_name("observed_test.go.txt").read_text(encoding="utf-8")
    generated["elastickv_observed_test.go"] = (sources["wal.go"][0].with_name("elastickv_observed_test.go"), tests)

    output.mkdir(parents=True, exist_ok=False)
    # Go rejects overlay keys within GOMODCACHE. Local replacement paths
    # point at read-only module sources through symlinks outside GOMODCACHE.
    module_file = output / "observer.mod"
    shutil.copyfile(project_mod, module_file)
    shutil.copyfile(project_mod.with_suffix(".sum"), module_file.with_suffix(".sum"))
    links = {}
    for name, link_name in ((SERVER, "etcd-server"), (PKG, "etcd-pkg")):
        link = output / link_name
        link.symlink_to(module_roots[name], target_is_directory=True)
        links[module_roots[name]] = link
        go("mod", "edit", f"-modfile={module_file}", f"-replace={name}={link}")

    replacements = {}
    for filename, (source, contents) in generated.items():
        destination = output / filename
        destination.write_text(contents, encoding="utf-8")
        subprocess.run(["gofmt", "-w", str(destination)], check=True)
        for module_root, link in links.items():
            if source.is_relative_to(module_root):
                replacements[str(link / source.relative_to(module_root))] = str(destination)
                break
    overlay = output / "overlay.json"
    overlay.write_text(json.dumps({"Replace": replacements}, indent=2) + "\n", encoding="utf-8")
    return overlay


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output", type=Path, help="new directory for generated overlay files")
    args = parser.parse_args()
    try:
        print(build(args.output.resolve()))
    except (OSError, KeyError, ValueError, subprocess.CalledProcessError) as err:
        parser.exit(1, f"walobserver: {err}\n")


if __name__ == "__main__":
    main()
