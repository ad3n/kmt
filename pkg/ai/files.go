package ai

import (
	"crypto/rand"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
)

type (
	localFile struct {
		info fs.FileInfo
		path string
		body string
	}

	change struct {
		localFile
		content string
		staged  string
		backup  string
	}

	batch struct {
		root    *os.Root
		changes []change
		dirs    []string
	}
)

func inspectPath(root *os.Root, path string) (fs.FileInfo, error) {
	part := ""
	for _, name := range strings.Split(path, string(filepath.Separator)) {
		part = filepath.Join(part, name)
		info, err := root.Lstat(part)
		if errors.Is(err, os.ErrNotExist) {
			return nil, nil
		}

		if err != nil {
			return nil, err
		}

		if part == path && info.Mode().IsRegular() {
			return info, nil
		}

		if !info.IsDir() || part == path {
			return nil, fmt.Errorf("unexpected file type or symlink at %s", part)
		}
	}

	return nil, errors.New("invalid installation path")
}

func readLocal(root *os.Root, path string) (result localFile, err error) {
	result.path = path
	result.info, err = inspectPath(root, path)
	if err != nil || result.info == nil {
		return result, err
	}

	file, err := root.Open(path)
	if err != nil {
		return result, err
	}
	defer func() { err = errors.Join(err, file.Close()) }()

	const limit = 1 << 20
	data, err := io.ReadAll(io.LimitReader(file, limit+1))
	if err != nil {
		return result, err
	}

	if len(data) > limit {
		return result, fmt.Errorf("%s exceeds the 1 MiB agent settings limit", path)
	}

	result.body = string(data)

	return result, nil
}

func (b *batch) add(file localFile, content string) {
	b.changes = append(b.changes, change{localFile: file, content: content})
}

func (b *batch) prepare(c *change) error {
	if c.content == "" {
		return nil
	}

	dir := ""
	for _, part := range strings.Split(filepath.Dir(c.path), string(filepath.Separator)) {
		dir = filepath.Join(dir, part)
		if dir == "." {
			continue
		}

		err := b.root.Mkdir(dir, 0755)
		if err == nil {
			b.dirs = append(b.dirs, dir)

			continue
		}

		if !errors.Is(err, os.ErrExist) {
			return err
		}

		info, err := b.root.Lstat(dir)
		if err != nil {
			return err
		}

		if !info.IsDir() {
			return fmt.Errorf("unsafe installation directory %s", dir)
		}
	}

	path := filepath.Join(dir, ".kmt-"+rand.Text())
	mode := fs.FileMode(0644)
	if c.info != nil {
		mode = c.info.Mode().Perm()
	}

	f, err := b.root.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, mode)
	if err != nil {
		return err
	}

	c.staged = path
	_, err = f.WriteString(c.content)

	return errors.Join(err, f.Close())
}

func (b *batch) commit(c *change) error {
	current, err := inspectPath(b.root, c.path)
	if err != nil {
		return err
	}

	if c.info == nil {
		if current != nil {
			return fmt.Errorf("%s already exists", c.path)
		}

		return b.root.Link(c.staged, c.path)
	}

	if current == nil || !os.SameFile(current, c.info) || current.Size() != c.info.Size() || !current.ModTime().Equal(c.info.ModTime()) {
		return fmt.Errorf("%s changed during installation", c.path)
	}

	backup := filepath.Join(filepath.Dir(c.path), ".kmt-backup-"+rand.Text())
	if err := b.root.Link(c.path, backup); err != nil {
		return err
	}

	c.backup = backup
	if c.content == "" {
		return b.root.Remove(c.path)
	}

	return b.root.Rename(c.staged, c.path)
}

func (b *batch) finish(done int, failed bool) (err error) {
	for i := len(b.changes) - 1; i >= 0; i-- {
		c := b.changes[i]
		if failed && i < done {
			if c.backup != "" {
				if restore := b.root.Rename(c.backup, c.path); restore != nil {
					err = errors.Join(err, fmt.Errorf("restore %s from %s: %w", c.path, c.backup, restore))
				}

				continue
			}

			err = errors.Join(err, b.root.Remove(c.path))
		}

		if c.backup != "" {
			err = errors.Join(err, b.root.Remove(c.backup))
		}

		if c.staged != "" {
			err = errors.Join(err, b.root.Remove(c.staged))
		}
	}

	if failed {
		for i := len(b.dirs) - 1; i >= 0; i-- {
			err = errors.Join(err, b.root.Remove(b.dirs[i]))
		}
	}

	return err
}

func (b *batch) run() (err error) {
	done := 0
	defer func() { err = errors.Join(err, b.finish(done, err != nil)) }()

	for i := range b.changes {
		if err := b.prepare(&b.changes[i]); err != nil {
			return err
		}
	}

	for i := range b.changes {
		c := &b.changes[i]
		if err := b.commit(c); err != nil {
			return err
		}

		if c.info != nil {
			c.staged = ""
		}

		done++
	}

	return nil
}

func removeEmpty(root *os.Root, dir string) error {
	entries, err := fs.ReadDir(root.FS(), dir)
	if err != nil || len(entries) > 0 {
		return err
	}

	return root.Remove(dir)
}
