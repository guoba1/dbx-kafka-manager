package main

import (
	"encoding/json"
	"fmt"
	"log"
	"os"
	"runtime"
	"runtime/debug"
	"sync"

	dbxpluginsdk "github.com/t8y2/dbx/plugins/sdk/go/dbx-plugin-sdk"
)

const (
	pluginID      = "com.ycfm.dbx.kafka-manager"
	pluginVersion = "0.6.2"
)

type plugin struct {
	mutex sync.Mutex
	conns map[string]*kafkaConn
}

func (p *plugin) Handle(
	_ dbxpluginsdk.RequestContext,
	method string,
	params json.RawMessage,
	_ *dbxpluginsdk.Emitter,
) (result any, pluginErr *dbxpluginsdk.PluginError) {
	// A panic in one RPC must not take the whole sidecar down: DBX would then
	// lose every cached connection and report "missing broker address".
	defer func() {
		if recovered := recover(); recovered != nil {
			result = nil
			pluginErr = dbxpluginsdk.NewError(-32603, fmt.Sprintf("内部错误: %v", recovered))
		}
	}()

	switch method {
	case "connection/test":
		return p.connectionTest(params)
	case "connection/connect":
		c, err := p.connectionByID(params)
		if err != nil {
			return nil, err
		}
		if err := c.ensureClient(); err != nil {
			return nil, dbxpluginsdk.NewError(-32000, err.Error())
		}
		return map[string]any{"success": true}, nil
	case "connection/disconnect":
		connID, _ := parseString(params, "connection", "id")
		if connID == "" {
			connID, _ = parseString(params, "connectionId")
		}
		p.mutex.Lock()
		c := p.conns[connID]
		delete(p.conns, connID)
		p.mutex.Unlock()
		if c != nil {
			c.close()
		}
		return map[string]any{"success": true}, nil
	case "connection/action":
		return nil, dbxpluginsdk.NewError(-32601, "unsupported action")
	}

	c, err := p.connectionByID(params)
	if err != nil {
		return nil, err
	}

	switch method {
	case "kafka/overview":
		return wrap(c.overview())
	case "kafka/topics":
		return wrap(c.topics(boolAtAny(params, "refresh")))
	case "kafka/topicDetail":
		topic, _ := parseString(params, "topic")
		return wrap(c.topicDetail(topic))
	case "kafka/messages":
		return wrap(c.messages(params))
	case "kafka/message":
		return wrap(c.singleMessage(params))
	case "kafka/produce":
		return wrap(c.produce(params))
	case "kafka/createTopic":
		return wrap(c.createTopic(params))
	case "kafka/deleteTopic":
		topic, _ := parseString(params, "topic")
		return wrap(c.deleteTopic(topic))
	case "kafka/groups":
		return wrap(c.groups(params))
	case "kafka/topicGroups":
		topic, _ := parseString(params, "topic")
		return wrap(c.topicGroups(topic))
	case "kafka/groupDetail":
		group, _ := parseString(params, "group")
		return wrap(c.groupDetail(group, params))
	}
	return nil, dbxpluginsdk.MethodNotFound(method)
}

func wrap(value any, err error) (any, *dbxpluginsdk.PluginError) {
	if err != nil {
		return nil, dbxpluginsdk.NewError(-32000, err.Error())
	}
	return value, nil
}

func (p *plugin) connectionTest(params json.RawMessage) (any, *dbxpluginsdk.PluginError) {
	cfg, err := connectionConfig(params)
	if err != nil {
		return nil, dbxpluginsdk.NewError(-32602, err.Error())
	}
	probe := &kafkaConn{id: cfg.ID + "#test", cfg: cfg}
	if err := probe.ensureClient(); err != nil {
		return nil, dbxpluginsdk.NewError(-32000, err.Error())
	}
	defer probe.close()
	overview, err := probe.overview()
	if err != nil {
		return nil, dbxpluginsdk.NewError(-32000, err.Error())
	}
	message := fmt.Sprintf("连接成功：%s，%d 个 Broker", overview.ClusterID, len(overview.Brokers))
	return map[string]any{"success": true, "message": message}, nil
}

func (p *plugin) connectionByID(params json.RawMessage) (*kafkaConn, *dbxpluginsdk.PluginError) {
	connID, _ := parseString(params, "connectionId")
	if connID == "" {
		connID, _ = parseString(params, "connection", "id")
	}
	if connID == "" {
		return nil, dbxpluginsdk.NewError(-32602, "missing connection id")
	}

	p.mutex.Lock()
	existing := p.conns[connID]
	p.mutex.Unlock()
	if existing != nil {
		return existing, nil
	}

	cfg, err := connectionConfig(params)
	if err != nil {
		// The workbench only carries the connection id; if DBX never ran the
		// connect lifecycle the broker address is missing. Fall back to the
		// config remembered from an earlier connect of the same connection.
		if stored, ok := loadStoredConn(connID); ok {
			cfg = stored
		} else {
			return nil, dbxpluginsdk.NewError(-32602, err.Error()+"；请在 DBX 里重新打开一次这个连接")
		}
	}
	if cfg.ID == "" {
		cfg.ID = connID
	}
	c := &kafkaConn{id: connID, cfg: cfg}
	if err := c.ensureClient(); err != nil {
		return nil, dbxpluginsdk.NewError(-32000, err.Error())
	}
	p.mutex.Lock()
	if p.conns == nil {
		p.conns = map[string]*kafkaConn{}
	}
	p.conns[connID] = c
	p.mutex.Unlock()
	return c, nil
}

func main() {
	// A console like this never needs a big heap; keep the resident set flat.
	debug.SetGCPercent(40)
	debug.SetMemoryLimit(192 << 20)
	if runtime.NumCPU() > 4 {
		runtime.GOMAXPROCS(4)
	}

	server := dbxpluginsdk.NewServer(dbxpluginsdk.Metadata{
		ID:           pluginID,
		Version:      pluginVersion,
		Capabilities: []string{"connections", "events"},
	}, &plugin{conns: map[string]*kafkaConn{}})
	if err := server.Serve(); err != nil {
		log.New(os.Stderr, "", 0).Println(err)
	}
}
