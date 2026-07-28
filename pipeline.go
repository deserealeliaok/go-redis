package redis

import (
	"context"
	"fmt"
)

func (c *Pipeline) Exec(ctx context.Context) error {
	cmds := c.cmds
	c.cmds = nil

	// 1. Write commands to buffer
	for _, cmd := range cmds {
		if err := c.writeCmd(cmd); err != nil {
			return c.setErr(cmds, err)
		}
	}

	// 2. Flush buffer and check for write errors
	if err := c.writer.Flush(); err != nil {
		// Mark connection as bad to prevent reuse
		c.conn.MarkBad()
		return c.setErr(cmds, err)
	}

	// 3. Read responses only if write succeeded
	for _, cmd := range cmds {
		if err := cmd.readReply(c.reader); err != nil {
			return err
		}
	}

	return nil
}

func (c *Pipeline) setErr(cmds []Cmder, err error) error {
	for _, cmd := range cmds {
		cmd.setErr(err)
	}
	return err
}