package ai

import (
	"crypto/rand"
	"errors"
	"io/fs"
	"os"
	"path/filepath"

	"github.com/ad3n/kmt/v3/pkg/config"
)

func apply(root *os.Root, row Result) (err error) {
	dir := filepath.Dir(row.Path)
	if row.Action == "uninstall" {
		if err := root.Remove(row.Path); err != nil {
			return err
		}

		entries, err := fs.ReadDir(root.FS(), dir)
		if err != nil {
			return err
		}

		if len(entries) == 0 {
			return root.Remove(dir)
		}

		return nil
	}

	return publish(root, row, skill(config.VERSION_STRING))
}

func publish(root *os.Root, row Result, content string) (err error) {
	dir := filepath.Dir(row.Path)
	if err := root.MkdirAll(dir, 0755); err != nil {
		return err
	}

	tmp := filepath.Join(dir, ".kmt-"+rand.Text())
	file, err := root.OpenFile(tmp, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0644)
	if err != nil {
		return err
	}
	defer func() {
		if tmp != "" {
			err = errors.Join(err, root.Remove(tmp))
		}
	}()

	_, writeErr := file.WriteString(content)
	if err := errors.Join(writeErr, file.Close()); err != nil {
		return err
	}

	if row.Action == "install" {
		return root.Link(tmp, row.Path)
	}

	status, version, err := inspect(root, row.Path)
	if err != nil {
		return err
	}

	if status != row.Status || version != row.Version {
		return errors.New("skill changed during update")
	}

	if err := root.Rename(tmp, row.Path); err != nil {
		return err
	}

	tmp = ""

	return nil
}
