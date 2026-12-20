//go:build unix

package config

import (
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"syscall"
)

func ReadPrivate(path string) (data []byte, err error) {
	f, err := os.OpenFile(path, os.O_RDONLY|syscall.O_NOFOLLOW|syscall.O_NONBLOCK, 0)
	if err != nil {
		return nil, err
	}
	defer func() {
		if errClose := f.Close(); errClose != nil && err == nil {
			data, err = nil, errClose
		}
	}()
	info, err := f.Stat()
	if err != nil || !info.Mode().IsRegular() || info.Mode() != 0600 {
		return nil, fmt.Errorf("%s: expected private regular file with mode 0600", path)
	}
	return io.ReadAll(f)
}

func PrivateDir(dir string) bool {
	info, err := os.Lstat(dir)
	return err == nil && info.IsDir() && info.Mode() == os.ModeDir|0700
}

func EnsurePrivateDir(dir string) error {
	if err := os.MkdirAll(dir, 0700); err != nil {
		return err
	}
	if !PrivateDir(dir) {
		return fmt.Errorf("%s: expected private directory with mode 0700", dir)
	}
	return nil
}

func SyncDir(dir string) error {
	f, err := os.Open(dir)
	if err != nil {
		return err
	}
	errSync := f.Sync()
	errClose := f.Close()
	if errSync != nil {
		return errSync
	}
	return errClose
}

func LockConfig(configPath string) (*os.File, error) {
	dir := filepath.Dir(configPath)
	if !PrivateDir(dir) {
		return nil, fmt.Errorf("%s: expected private directory with mode 0700", dir)
	}
	lockPath := filepath.Join(dir, "."+filepath.Base(configPath)+".lock")
	f, err := os.OpenFile(lockPath, os.O_RDWR|os.O_CREATE|syscall.O_NOFOLLOW|syscall.O_NONBLOCK, 0600)
	if err != nil {
		return nil, err
	}
	info, err := f.Stat()
	if err != nil || !info.Mode().IsRegular() || info.Mode() != 0600 {
		_ = f.Close()
		return nil, fmt.Errorf("%s: expected private regular file with mode 0600", lockPath)
	}
	if err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX); err != nil {
		_ = f.Close()
		return nil, err
	}
	return f, nil
}

func CreatePrivate(path string, data []byte) error {
	dir := filepath.Dir(path)
	if !PrivateDir(dir) {
		return fmt.Errorf("%s: expected private directory with mode 0700", dir)
	}
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL|syscall.O_NOFOLLOW, 0600)
	if err != nil {
		return err
	}
	_, err = f.Write(data)
	if err == nil {
		err = f.Sync()
	}
	if err = errors.Join(err, f.Close()); err != nil {
		_ = os.Remove(path)
		return err
	}
	return SyncDir(dir)
}

func WriteAtomic(path string, data []byte) (bool, error) {
	dir := filepath.Dir(path)
	if !PrivateDir(dir) {
		return false, fmt.Errorf("%s: expected private directory with mode 0700", dir)
	}
	if info, err := os.Lstat(path); err == nil {
		if !info.Mode().IsRegular() || info.Mode() != 0600 {
			return false, fmt.Errorf("%s: expected private regular file with mode 0600", path)
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return false, err
	}
	f, err := os.CreateTemp(dir, "."+filepath.Base(path)+".*")
	if err != nil {
		return false, err
	}
	tmp := f.Name()
	_, err = f.Write(data)
	if err == nil {
		err = f.Sync()
	}
	if err = errors.Join(err, f.Close()); err != nil {
		_ = os.Remove(tmp)
		return false, err
	}
	if err := os.Rename(tmp, path); err != nil {
		_ = os.Remove(tmp)
		return false, err
	}
	return true, SyncDir(dir)
}

func CreateUniqueToken(dir, prefix, configBase, token string) (string, error) {
	var b [8]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", err
	}
	name := prefix + "-" + hex.EncodeToString(b[:]) + ".token"
	if name == configBase {
		return "", fmt.Errorf("%s: token file would replace the config", filepath.Join(dir, name))
	}
	if err := CreatePrivate(filepath.Join(dir, name), []byte(token+"\n")); err != nil {
		return "", err
	}
	return name, nil
}
