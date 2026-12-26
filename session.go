package orda

import (
	"crypto/pbkdf2"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
)

// FileSession keeps 4D session cookies between processes, so each process does not take a licence.
//
// Every server and login pair gets its own file, Path.<id>. The id is derived from the full credentials
// with a random key kept in Path.key, so a wrong password can never find someone else's session.
// A session is only written once 4D has accepted a request made with it.
type FileSession struct{ Path string }

func (f FileSession) open(identity string) (*sessionFile, error) {
	var key []byte
	err := exclusive(f.Path+".lock", func() (err error) {
		if key, err = os.ReadFile(f.Path + ".key"); errors.Is(err, fs.ErrNotExist) {
			key = make([]byte, 32)
			rand.Read(key)
			err = writeFile(f.Path+".key", key)
		}
		return err
	})
	if err != nil {
		return nil, usage("cannot use session files at %s: %v", f.Path, err)
	}
	id, err := pbkdf2.Key(sha256.New, identity, key, 20000, 16)
	if err != nil {
		return nil, err
	}
	name := hex.EncodeToString(id)
	return &sessionFile{path: f.Path + "." + name, lock: f.Path + ".lock" + name[:1]}, nil
}

type sessionFile struct{ path, lock string }

func (s *sessionFile) load() map[string]string {
	var c map[string]string
	if data, err := os.ReadFile(s.path); err == nil {
		_ = json.Unmarshal(data, &c)
	}
	return c
}

func (s *sessionFile) save(cookies map[string]string) error {
	data, _ := json.Marshal(cookies)
	return writeFile(s.path, data)
}

func writeFile(path string, data []byte) error {
	f, err := os.CreateTemp(filepath.Dir(path), ".orda") // mode 0600
	if err != nil {
		return err
	}
	_, err = f.Write(data)
	if err = errors.Join(err, f.Close()); err == nil {
		err = os.Rename(f.Name(), path)
	}
	if err != nil {
		os.Remove(f.Name())
	}
	return err
}

func removeFile(path string) { _ = os.Remove(path) }
