package main

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/sasl/plain"
	"github.com/twmb/franz-go/pkg/sasl/scram"
)

type connConfig struct {
	ID        string
	Seeds     []string
	ClientID  string
	Timeout   time.Duration
	Mechanism string
	Username  string
	Password  string
	TLS       bool
	TLSVerify bool
}

type clusterInfo struct {
	ClusterID  string        `json:"clusterId"`
	Controller int32         `json:"controller"`
	Brokers    []brokerBrief `json:"brokers"`
}

type brokerBrief struct {
	ID   int32  `json:"id"`
	Host string `json:"host"`
	Port int32  `json:"port"`
	Rack string `json:"rack,omitempty"`
}

type kafkaConn struct {
	id   string
	cfg  connConfig
	lock sync.Mutex

	client *kgo.Client
	admin  *kadm.Client
	cached *clusterInfo

	// Consumers are reused across queries and split into lanes so several
	// connections stream data at once (see fetchLanes).
	slots    []*fetchSlot
	slotLock sync.Mutex
	fetchLock sync.Mutex

	// Listing every topic on a 7000-topic cluster costs hundreds of
	// milliseconds; switching workbench tabs re-asks for it.
	topicsCache  map[string]any
	topicsCached time.Time
}

// ---------------------------------------------------------------- config

func connectionConfig(params json.RawMessage) (connConfig, error) {
	root := paramsMap(params)
	connection := mapAt(root, "connection")
	runtime := mapAt(root, "runtime")
	config := mapAt(connection, "config")
	secret := mapAt(connection, "secret")

	cfg := connConfig{
		ID:        strAt(connection, "id"),
		ClientID:  firstNonEmpty(strAt(config, "client_id"), "dbx-kafka-manager"),
		Mechanism: strings.ToLower(firstNonEmpty(strAt(config, "sasl_mechanism"), "none")),
		Username:  firstNonEmpty(strAt(config, "username"), strAt(connection, "username")),
		Password:  firstNonEmpty(strAt(secret, "password"), strAt(config, "password"), strAt(connection, "password")),
		TLS:       boolAt(config, "tls"),
		TLSVerify: !boolAt(config, "tls_skip_verify"),
	}
	timeout := intAtAny(config, "timeout_secs", 10)
	if timeout <= 0 {
		timeout = 10
	}
	cfg.Timeout = time.Duration(timeout) * time.Second

	// One address field is enough: it accepts "host", "host:port" or a comma
	// separated list. bootstrap_servers is still read for old connections.
	port := firstPos(intAtAny(runtime, "port", 0), intAtAny(connection, "port", 0), 9092)
	raw := strAt(config, "bootstrap_servers")
	if strings.TrimSpace(raw) == "" {
		raw = firstNonEmpty(strAt(runtime, "host"), strAt(connection, "host"))
	}
	for _, part := range strings.Split(raw, ",") {
		item := strings.TrimSpace(part)
		if item == "" {
			continue
		}
		if !strings.Contains(item, ":") {
			item = fmt.Sprintf("%s:%d", item, port)
		}
		cfg.Seeds = append(cfg.Seeds, item)
	}
	if len(cfg.Seeds) == 0 {
		return connConfig{}, errors.New("请填写 Broker 地址")
	}
	return cfg, nil
}

func (a *kafkaConn) baseOptions() []kgo.Opt {
	opts := []kgo.Opt{
		kgo.SeedBrokers(a.cfg.Seeds...),
		kgo.ClientID(a.cfg.ClientID),
		kgo.DialTimeout(a.cfg.Timeout),
		kgo.RequestTimeoutOverhead(10 * time.Second),
		kgo.MetadataMaxAge(30 * time.Second),
		// Small fetch windows keep the sidecar's resident memory flat.
		kgo.FetchMaxBytes(6 << 20),
		kgo.FetchMaxPartitionBytes(1 << 20),
		kgo.FetchMaxWait(100 * time.Millisecond),
		kgo.BrokerMaxReadBytes(16 << 20),
		kgo.MaxBufferedRecords(200),
		kgo.ProducerLinger(2 * time.Millisecond),
	}
	if a.cfg.TLS {
		opts = append(opts, kgo.DialTLSConfig(&tls.Config{
			InsecureSkipVerify: !a.cfg.TLSVerify,
			MinVersion:         tls.VersionTLS12,
		}))
	}
	switch a.cfg.Mechanism {
	case "plain":
		opts = append(opts, kgo.SASL(plain.Auth{User: a.cfg.Username, Pass: a.cfg.Password}.AsMechanism()))
	case "scram-sha-256", "scram256":
		opts = append(opts, kgo.SASL(scram.Auth{User: a.cfg.Username, Pass: a.cfg.Password}.AsSha256Mechanism()))
	case "scram-sha-512", "scram512":
		opts = append(opts, kgo.SASL(scram.Auth{User: a.cfg.Username, Pass: a.cfg.Password}.AsSha512Mechanism()))
	}
	return opts
}

func (a *kafkaConn) ensureClient() error {
	a.lock.Lock()
	defer a.lock.Unlock()
	if a.client != nil {
		return nil
	}
	client, err := kgo.NewClient(a.baseOptions()...)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(context.Background(), a.cfg.Timeout)
	defer cancel()
	if err := client.Ping(ctx); err != nil {
		client.Close()
		return fmt.Errorf("无法连接 Kafka: %w", err)
	}
	a.client = client
	a.admin = kadm.NewClient(client)
	a.cached = nil
	saveStoredConn(a.cfg)
	return nil
}

func (a *kafkaConn) close() {
	a.lock.Lock()
	defer a.lock.Unlock()
	a.slotLock.Lock()
	for _, slot := range a.slots {
		if slot != nil && slot.client != nil {
			slot.client.Close()
		}
	}
	a.slots = nil
	a.slotLock.Unlock()
	if a.client != nil {
		a.client.Close()
	}
	a.client = nil
	a.admin = nil
	a.cached = nil
}

func (a *kafkaConn) ctx() (context.Context, context.CancelFunc) {
	return context.WithTimeout(context.Background(), 30*time.Second)
}

// ---------------------------------------------------------------- overview

func (a *kafkaConn) invalidateTopics() {
	a.lock.Lock()
	a.topicsCache = nil
	a.lock.Unlock()
}

func (a *kafkaConn) overview() (*clusterInfo, error) {
	if err := a.ensureClient(); err != nil {
		return nil, err
	}
	a.lock.Lock()
	cached := a.cached
	a.lock.Unlock()
	if cached != nil {
		return cached, nil
	}

	ctx, cancel := a.ctx()
	defer cancel()
	// Ask for brokers only: pulling partition metadata for 7000 topics just to
	// paint a header would cost tens of megabytes.
	meta, err := a.admin.BrokerMetadata(ctx)
	if err != nil {
		return nil, err
	}

	info := &clusterInfo{ClusterID: meta.Cluster, Controller: meta.Controller}
	for _, broker := range meta.Brokers {
		rack := ""
		if broker.Rack != nil {
			rack = *broker.Rack
		}
		info.Brokers = append(info.Brokers, brokerBrief{ID: broker.NodeID, Host: broker.Host, Port: broker.Port, Rack: rack})
	}
	sort.Slice(info.Brokers, func(i, j int) bool { return info.Brokers[i].ID < info.Brokers[j].ID })
	if info.ClusterID == "" {
		info.ClusterID = strings.Join(a.cfg.Seeds, ",")
	}

	a.lock.Lock()
	a.cached = info
	a.lock.Unlock()
	return info, nil
}

// ---------------------------------------------------------------- topics

type topicBrief struct {
	Name       string `json:"name"`
	Partitions int    `json:"partitions"`
	Replicas   int    `json:"replicas"`
	Internal   bool   `json:"internal"`
}

func (a *kafkaConn) topics(force bool) (map[string]any, error) {
	if err := a.ensureClient(); err != nil {
		return nil, err
	}
	a.lock.Lock()
	cached, cachedAt := a.topicsCache, a.topicsCached
	a.lock.Unlock()
	if !force && cached != nil && time.Since(cachedAt) < 60*time.Second {
		return cached, nil
	}

	ctx, cancel := a.ctx()
	defer cancel()
	details, err := a.admin.ListTopics(ctx)
	if err != nil {
		return nil, err
	}
	list := make([]topicBrief, 0, len(details))
	for name, detail := range details {
		if detail.Err != nil {
			continue
		}
		replicas := 0
		for _, part := range detail.Partitions {
			if len(part.Replicas) > replicas {
				replicas = len(part.Replicas)
			}
		}
		list = append(list, topicBrief{
			Name:       name,
			Partitions: len(detail.Partitions),
			Replicas:   replicas,
			Internal:   detail.IsInternal,
		})
	}
	sort.Slice(list, func(i, j int) bool { return list[i].Name < list[j].Name })
	result := map[string]any{"topics": list, "count": len(list)}
	a.lock.Lock()
	a.topicsCache = result
	a.topicsCached = time.Now()
	a.lock.Unlock()
	return result, nil
}

type partitionInfo struct {
	ID       int32   `json:"id"`
	Leader   int32   `json:"leader"`
	Replicas []int32 `json:"replicas"`
	ISR      []int32 `json:"isr"`
	Start    int64   `json:"start"`
	End      int64   `json:"end"`
	Count    int64   `json:"count"`
}

func (a *kafkaConn) topicDetail(topic string) (map[string]any, error) {
	if topic == "" {
		return nil, errors.New("缺少主题名称")
	}
	if err := a.ensureClient(); err != nil {
		return nil, err
	}
	ctx, cancel := a.ctx()
	defer cancel()

	details, err := a.admin.ListTopics(ctx, topic)
	if err != nil {
		return nil, err
	}
	detail, ok := details[topic]
	if !ok || detail.Err != nil {
		return nil, fmt.Errorf("主题不存在: %s", topic)
	}

	starts, _ := a.admin.ListStartOffsets(ctx, topic)
	ends, _ := a.admin.ListEndOffsets(ctx, topic)

	partitions := make([]partitionInfo, 0, len(detail.Partitions))
	for id, part := range detail.Partitions {
		info := partitionInfo{ID: id, Leader: part.Leader, Replicas: part.Replicas, ISR: part.ISR}
		if start, ok := starts.Lookup(topic, id); ok {
			info.Start = start.Offset
		}
		if end, ok := ends.Lookup(topic, id); ok {
			info.End = end.Offset
		}
		if info.End > info.Start {
			info.Count = info.End - info.Start
		}
		partitions = append(partitions, info)
	}
	sort.Slice(partitions, func(i, j int) bool { return partitions[i].ID < partitions[j].ID })

	configs := map[string]string{}
	if resources, err := a.admin.DescribeTopicConfigs(ctx, topic); err == nil {
		for _, resource := range resources {
			for _, item := range resource.Configs {
				if value := item.MaybeValue(); value != "" {
					configs[item.Key] = value
				}
			}
		}
	}

	return map[string]any{
		"topic":      topic,
		"partitions": partitions,
		"configs":    configs,
	}, nil
}

func (a *kafkaConn) createTopic(params json.RawMessage) (map[string]any, error) {
	values := paramsMap(params)
	topic := strAt(values, "topic")
	if topic == "" {
		return nil, errors.New("缺少主题名称")
	}
	partitions := int32(intAtAny(values, "partitions", 3))
	replication := int16(intAtAny(values, "replication", 1))
	if err := a.ensureClient(); err != nil {
		return nil, err
	}
	ctx, cancel := a.ctx()
	defer cancel()
	response, err := a.admin.CreateTopic(ctx, partitions, replication, nil, topic)
	if err != nil {
		return nil, err
	}
	if response.Err != nil {
		return nil, response.Err
	}
	a.invalidateTopics()
	return map[string]any{"success": true, "topic": topic}, nil
}

func (a *kafkaConn) deleteTopic(topic string) (map[string]any, error) {
	if topic == "" {
		return nil, errors.New("缺少主题名称")
	}
	if err := a.ensureClient(); err != nil {
		return nil, err
	}
	ctx, cancel := a.ctx()
	defer cancel()
	response, err := a.admin.DeleteTopic(ctx, topic)
	if err != nil {
		return nil, err
	}
	if response.Err != nil {
		return nil, response.Err
	}
	a.invalidateTopics()
	return map[string]any{"success": true}, nil
}

// ---------------------------------------------------------------- messages

type messageItem struct {
	Partition int32             `json:"partition"`
	Offset    int64             `json:"offset"`
	Timestamp int64             `json:"timestamp"`
	Key       string            `json:"key"`
	Value     string            `json:"value"`
	Size      int               `json:"size"`
	Truncated bool              `json:"truncated"`
	Headers   map[string]string `json:"headers,omitempty"`
}

// previewBytes keeps a 500-message page inside a few hundred kilobytes.
const previewBytes = 1200

func (a *kafkaConn) messages(params json.RawMessage) (map[string]any, error) {
	values := paramsMap(params)
	topic := strAt(values, "topic")
	if topic == "" {
		return nil, errors.New("缺少主题名称")
	}
	partition := int32(intAtAny(values, "partition", -1))
	mode := strings.ToLower(firstNonEmpty(strAt(values, "mode"), "latest"))
	offset := int64(intAtAny(values, "offset", 0))
	count := intAtAny(values, "count", 100)
	if count <= 0 {
		count = 100
	}
	if count > 10000 {
		count = 10000
	}
	search := strings.ToLower(strAt(values, "search"))

	// Paging cursor: {partition: offset} of the oldest record already loaded.
	cursor := map[int32]int64{}
	if mode == "cursor" {
		for key, value := range mapAt(values, "from") {
			id, convErr := strconv.Atoi(key)
			if convErr != nil {
				continue
			}
			if number, ok := value.(float64); ok {
				cursor[int32(id)] = int64(number)
			}
		}
	}

	if err := a.ensureClient(); err != nil {
		return nil, err
	}
	started := time.Now()
	ctx, cancel := a.ctx()
	defer cancel()

	ends, err := a.admin.ListEndOffsets(ctx, topic)
	if err != nil {
		return nil, err
	}
	listMs := time.Since(started).Milliseconds()

	endParts, ok := ends[topic]
	if !ok {
		return nil, fmt.Errorf("主题不存在: %s", topic)
	}

	// "latest" only needs the high watermark: skipping the low-watermark round
	// trip removes one full broker round trip from the common path.
	var starts kadm.ListedOffsets
	if mode != "latest" {
		starts, err = a.admin.ListStartOffsets(ctx, topic)
		if err != nil {
			return nil, err
		}
	}

	// Candidates per partition: reading `count` records from every partition
	// scales with partition count, and every extra candidate is bytes on the
	// wire. `count/partitions + 2` leaves enough slack to sort the newest N.
	perPartition := count
	if selectedHint := len(endParts); selectedHint > 1 {
		perPartition = (count + selectedHint - 1) / selectedHint + 2
		if perPartition < 3 {
			perPartition = 3
		}
		if perPartition > count {
			perPartition = count
		}
	}

	// A search that only looks at the newest page is nearly useless: widen the
	// scan so a hit a few hundred messages back is still found.
	scanWindow := 0
	if search != "" {
		scanWindow = count * 4
		if scanWindow < 1200 {
			scanWindow = 1200
		}
		if scanWindow > 4000 {
			scanWindow = 4000
		}
		if len(endParts) > 1 {
			needed := (scanWindow + len(endParts) - 1) / len(endParts)
			if needed > perPartition {
				perPartition = needed
			}
		}
	}

	froms := map[int32]int64{}
	endAt := map[int32]int64{}
	selected := 0
	for id, high := range endParts {
		if partition >= 0 && id != partition {
			continue
		}
		low := int64(0)
		if starts != nil {
			if start, ok := starts.Lookup(topic, id); ok {
				low = start.Offset
			}
		}
		if high.Offset < low {
			high.Offset = low
		}
		var from, until int64
		switch mode {
		case "earliest":
			from = low
			until = high.Offset
		case "offset":
			from = offset
			if from < low {
				from = low
			}
			if from > high.Offset {
				from = high.Offset
			}
			until = high.Offset
		case "cursor":
			start, ok := cursor[id]
			if !ok {
				continue
			}
			until = start
			from = start - int64(perPartition)
			if from < low {
				from = low
			}
		default: // latest
			from = high.Offset - int64(perPartition)
			if from < low {
				from = low
			}
			until = high.Offset
		}
		if until <= from {
			continue
		}
		froms[id] = from
		endAt[id] = until
		selected++
	}
	if selected == 0 {
		return map[string]any{"topic": topic, "messages": []messageItem{}, "elapsedMs": time.Since(started).Milliseconds()}, nil
	}

	a.fetchLock.Lock()
	defer a.fetchLock.Unlock()

	fetchStarted := time.Now()

	ids := make([]int32, 0, len(froms))
	for id := range froms {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })

	// A single TCP connection to a remote cluster tops out at a few hundred
	// KB/s, so one consumer serialises the transfer no matter how many
	// partitions it owns. Spread partitions over several consumers.
	lanes := fetchLanes
	if len(ids) < lanes {
		lanes = len(ids)
	}
	if lanes < 1 {
		lanes = 1
	}

	// The list only shows a preview, so keep the whole page near 500 KB and let
	// the detail panel pull full values on demand.
	preview := previewBytes
	if count > 200 {
		preview = (500 << 10) / count
		if preview < 120 {
			preview = 120
		}
		if preview > previewBytes {
			preview = previewBytes
		}
	}

	deadlineMs := 8000 + (count/500)*1000
	if deadlineMs > 25000 {
		deadlineMs = 25000
	}
	fetchCtx, fetchCancel := context.WithTimeout(ctx, time.Duration(deadlineMs)*time.Millisecond)
	defer fetchCancel()

	results := make([]chunkResult, lanes)
	var wait sync.WaitGroup
	for lane := 0; lane < lanes; lane++ {
		wait.Add(1)
		go func(lane int) {
			defer wait.Done()
			subset := make(map[int32]int64, len(ids)/lanes+1)
			for index := lane; index < len(ids); index += lanes {
				id := ids[index]
				subset[id] = froms[id]
			}
			results[lane] = a.fetchChunk(fetchCtx, topic, lane, subset, endAt, perPartition, preview, search)
		}(lane)
	}
	wait.Wait()

	messages := make([]messageItem, 0, 256)
	polls := 0
	received := 0
	totalScanned := 0
	assignMs := int64(0)
	partial := false
	budgetExhausted := false
	for _, result := range results {
		messages = append(messages, result.items...)
		polls += result.polls
		received += result.bytes
		totalScanned += result.scanned
		if result.assignMs > assignMs {
			assignMs = result.assignMs
		}
		if result.partial {
			partial = true
		}
		if result.budgetHit {
			budgetExhausted = true
		}
	}

	// "earliest" is a forward scan, so the oldest records are the answer and
	// the list reads oldest-first; every other mode answers "what is newest".
	ascending := mode == "earliest"
	sort.Slice(messages, func(i, j int) bool {
		if messages[i].Timestamp != messages[j].Timestamp {
			if ascending {
				return messages[i].Timestamp < messages[j].Timestamp
			}
			return messages[i].Timestamp > messages[j].Timestamp
		}
		if ascending {
			return messages[i].Offset < messages[j].Offset
		}
		return messages[i].Offset > messages[j].Offset
	})
	if len(messages) > count {
		messages = messages[:count]
	}

	// Where the next "load more" page starts: the oldest offset already read.
	next := make(map[string]int64, len(froms))
	for id, from := range froms {
		next[strconv.Itoa(int(id))] = from
	}
	for _, item := range messages {
		key := strconv.Itoa(int(item.Partition))
		if current, ok := next[key]; ok && item.Offset < current {
			next[key] = item.Offset
		}
	}

	return map[string]any{
		"topic":     topic,
		"messages":  messages,
		"next":      next,
		"lanes":     lanes,
		"scanned":   totalScanned,
		"window":    perPartition * selected,
		"elapsedMs": time.Since(started).Milliseconds(),
		"timings": map[string]int64{
			"listMs":   listMs,
			"assignMs": assignMs,
			"fetchMs":  time.Since(fetchStarted).Milliseconds(),
			"polls":    int64(polls),
			"bytes":    int64(received),
		},
		"partial":   partial,
		"truncated": budgetExhausted,
	}, nil
}

// fetchSlot owns one consumer client. Queries are split across a few slots so
// several TCP connections are moving data at once.
type fetchSlot struct {
	client *kgo.Client
	topic  string
	parts  map[int32]bool
	lock   sync.Mutex
}

const fetchLanes = 4

type chunkResult struct {
	items     []messageItem
	polls     int
	bytes     int
	scanned   int
	assignMs  int64
	partial   bool
	budgetHit bool
}

func (a *kafkaConn) slot(index int) *fetchSlot {
	a.slotLock.Lock()
	defer a.slotLock.Unlock()
	for len(a.slots) <= index {
		a.slots = append(a.slots, &fetchSlot{})
	}
	return a.slots[index]
}

// point moves the slot's consumer to the given offsets. Partitions are only
// re-assigned when the topic changes: remove/add makes franz-go refresh
// metadata, which is expensive on a cluster with thousands of topics.
func (s *fetchSlot) point(base []kgo.Opt, topic string, offsets map[int32]int64) (*kgo.Client, error) {
	s.lock.Lock()
	defer s.lock.Unlock()

	if s.client == nil {
		consume := map[string]map[int32]kgo.Offset{topic: {}}
		for id, from := range offsets {
			consume[topic][id] = kgo.NewOffset().At(from)
		}
		client, err := kgo.NewClient(append(base, kgo.ConsumePartitions(consume))...)
		if err != nil {
			return nil, err
		}
		s.client = client
		s.topic = topic
		s.parts = make(map[int32]bool, len(offsets))
		for id := range offsets {
			s.parts[id] = true
		}
		return client, nil
	}

	if s.topic != topic {
		previous := make([]int32, 0, len(s.parts))
		for id := range s.parts {
			previous = append(previous, id)
		}
		if len(previous) > 0 {
			s.client.RemoveConsumePartitions(map[string][]int32{s.topic: previous})
		}
		consume := map[string]map[int32]kgo.Offset{topic: {}}
		for id, from := range offsets {
			consume[topic][id] = kgo.NewOffset().At(from)
		}
		s.client.AddConsumePartitions(consume)
		s.topic = topic
		s.parts = make(map[int32]bool, len(offsets))
		for id := range offsets {
			s.parts[id] = true
		}
		return s.client, nil
	}

	missing := map[int32]kgo.Offset{}
	for id, from := range offsets {
		if !s.parts[id] {
			missing[id] = kgo.NewOffset().At(from)
		}
	}
	if len(missing) > 0 {
		s.client.AddConsumePartitions(map[string]map[int32]kgo.Offset{topic: missing})
		for id := range missing {
			s.parts[id] = true
		}
	}
	set := make(map[int32]kgo.EpochOffset, len(offsets))
	for id, from := range offsets {
		set[id] = kgo.EpochOffset{Offset: from, Epoch: -1}
	}
	s.client.SetOffsets(map[string]map[int32]kgo.EpochOffset{topic: set})
	return s.client, nil
}

// fetchChunk pulls one lane's partitions. Callers must hold fetchLock.
func (a *kafkaConn) fetchChunk(
	ctx context.Context,
	topic string,
	lane int,
	offsets map[int32]int64,
	endAt map[int32]int64,
	perPartition int,
	preview int,
	search string,
) chunkResult {
	result := chunkResult{}
	if len(offsets) == 0 {
		return result
	}

	assignStarted := time.Now()
	client, err := a.slot(lane).point(a.baseOptions(), topic, offsets)
	result.assignMs = time.Since(assignStarted).Milliseconds()
	if err != nil {
		result.partial = true
		return result
	}

	limit := perPartition * len(offsets)
	budget := 2 << 20
	empty := 0
	done := map[int32]bool{}
	const emptyLimit = 6

	for len(result.items) < limit {
		fetches := client.PollFetches(ctx)
		result.polls++
		if fetches.IsClientClosed() {
			break
		}
		if ctx.Err() != nil {
			result.partial = len(result.items) > 0
			break
		}
		collected := 0
		fetches.EachRecord(func(record *kgo.Record) {
			limitOffset, bounded := endAt[record.Partition]
			if !bounded || record.Offset >= limitOffset {
				return
			}
			if record.Offset+1 >= limitOffset {
				done[record.Partition] = true
			}
			from, ok := offsets[record.Partition]
			if !ok || record.Offset < from {
				return
			}
			collected++
			result.scanned++
			if len(result.items) >= limit || budget <= 0 {
				return
			}
			key := string(record.Key)
			if len(key) > 256 {
				key = key[:256]
			}
			value := string(record.Value)
			truncated := false
			if len(value) > preview {
				value = value[:preview]
				truncated = true
			}
			if search != "" && !strings.Contains(strings.ToLower(key), search) && !strings.Contains(strings.ToLower(value), search) {
				return
			}
			item := messageItem{
				Partition: record.Partition,
				Offset:    record.Offset,
				Timestamp: record.Timestamp.UnixMilli(),
				Key:       key,
				Value:     value,
				Size:      len(record.Value),
				Truncated: truncated,
			}
			if len(record.Headers) > 0 {
				item.Headers = make(map[string]string, len(record.Headers))
				for _, header := range record.Headers {
					item.Headers[header.Key] = string(header.Value)
				}
			}
			budget -= len(value) + len(key)
			result.bytes += len(record.Value) + len(record.Key)
			result.items = append(result.items, item)
		})
		if collected == 0 {
			empty++
			if empty >= emptyLimit {
				break
			}
		} else {
			empty = 0
		}
		if len(done) >= len(offsets) {
			break
		}
	}
	if budget <= 0 {
		result.budgetHit = true
	}
	return result
}

// singleMessage loads one record in full for the detail panel.
func (a *kafkaConn) singleMessage(params json.RawMessage) (map[string]any, error) {
	values := paramsMap(params)
	topic := strAt(values, "topic")
	if topic == "" {
		return nil, errors.New("缺少主题名称")
	}
	partition := int32(intAtAny(values, "partition", 0))
	offset := int64(intAtAny(values, "offset", 0))
	if err := a.ensureClient(); err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	a.fetchLock.Lock()
	defer a.fetchLock.Unlock()

	client, err := a.slot(0).point(a.baseOptions(), topic, map[int32]int64{partition: offset})
	if err != nil {
		return nil, err
	}

	for attempt := 0; attempt < 3; attempt++ {
		fetches := client.PollFetches(ctx)
		var found *kgo.Record
		fetches.EachRecord(func(record *kgo.Record) {
			if found == nil && record.Partition == partition && record.Offset == offset {
				found = record
			}
		})
		if found != nil {
			value := string(found.Value)
			truncated := false
			if len(value) > 256*1024 {
				value = value[:256*1024]
				truncated = true
			}
			item := messageItem{
				Partition: found.Partition,
				Offset:    found.Offset,
				Timestamp: found.Timestamp.UnixMilli(),
				Key:       string(found.Key),
				Value:     value,
				Size:      len(found.Value),
				Truncated: truncated,
			}
			if len(found.Headers) > 0 {
				item.Headers = make(map[string]string, len(found.Headers))
				for _, header := range found.Headers {
					item.Headers[header.Key] = string(header.Value)
				}
			}
			return map[string]any{"message": item}, nil
		}
		if len(fetches.Errors()) > 0 {
			break
		}
	}
	return nil, errors.New("该偏移量的消息已过期或被清理")
}

func (a *kafkaConn) produce(params json.RawMessage) (map[string]any, error) {
	values := paramsMap(params)
	topic := strAt(values, "topic")
	if topic == "" {
		return nil, errors.New("请选择目标主题")
	}
	partition := intAtAny(values, "partition", -1)
	key := strAt(values, "key")
	value := strAt(values, "value")
	if err := a.ensureClient(); err != nil {
		return nil, err
	}
	record := &kgo.Record{Topic: topic, Key: []byte(key), Value: []byte(value)}
	if partition >= 0 {
		record.Partition = int32(partition)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	results := a.client.ProduceSync(ctx, record)
	if err := results.FirstErr(); err != nil {
		return nil, err
	}
	return map[string]any{
		"success":   true,
		"partition": results[0].Record.Partition,
		"offset":    results[0].Record.Offset,
	}, nil
}

// ---------------------------------------------------------------- groups

type groupBrief struct {
	Group    string `json:"group"`
	State    string `json:"state"`
	Protocol string `json:"protocol"`
	Members  int    `json:"members"`
}

func (a *kafkaConn) groups(_ json.RawMessage) (map[string]any, error) {
	if err := a.ensureClient(); err != nil {
		return nil, err
	}
	ctx, cancel := a.ctx()
	defer cancel()
	listed, err := a.admin.ListGroups(ctx)
	if err != nil {
		return nil, err
	}
	names := make([]string, 0, len(listed))
	for name := range listed {
		names = append(names, name)
	}
	sort.Strings(names)

	// Describe at most 200 groups at a time: the panel is a browser, not a report.
	if len(names) > 200 {
		names = names[:200]
	}
	described, _ := a.admin.DescribeGroups(ctx, names...)

	groups := make([]groupBrief, 0, len(names))
	for _, name := range names {
		item := listed[name]
		brief := groupBrief{Group: name, State: item.State, Protocol: item.ProtocolType}
		if detail, ok := described[name]; ok && detail.Err == nil {
			brief.State = detail.State
			brief.Protocol = detail.ProtocolType
			brief.Members = len(detail.Members)
		}
		groups = append(groups, brief)
	}
	return map[string]any{"groups": groups, "count": len(groups)}, nil
}

// topicGroups lists only the consumer groups that have committed offsets on a
// topic. Kafka has no reverse lookup, so every group is probed for that topic.
func (a *kafkaConn) topicGroups(topic string) (map[string]any, error) {
	if topic == "" {
		return nil, errors.New("缺少主题名称")
	}
	if err := a.ensureClient(); err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 25*time.Second)
	defer cancel()

	listed, err := a.admin.ListGroups(ctx)
	if err != nil {
		return nil, err
	}
	names := make([]string, 0, len(listed))
	for name := range listed {
		names = append(names, name)
	}
	sort.Strings(names)
	truncated := false
	if len(names) > 300 {
		names = names[:300]
		truncated = true
	}

	described, _ := a.admin.DescribeGroups(ctx, names...)
	ends, _ := a.admin.ListEndOffsets(ctx, topic)

	type groupRow struct {
		Group      string `json:"group"`
		State      string `json:"state"`
		Protocol   string `json:"protocol"`
		Members    int    `json:"members"`
		Partitions int    `json:"partitions"`
		Lag        int64  `json:"lag"`
	}

	rows := make([]groupRow, 0, len(names))
	var mutex sync.Mutex
	var wait sync.WaitGroup
	slots := make(chan struct{}, 8)
	for _, name := range names {
		wait.Add(1)
		go func(name string) {
			defer wait.Done()
			slots <- struct{}{}
			defer func() { <-slots }()

			offsets, err := a.admin.FetchOffsetsForTopics(ctx, name, topic)
			if err != nil {
				return
			}
			partitions, ok := offsets[topic]
			if !ok || len(partitions) == 0 {
				return
			}
			row := groupRow{Group: name, State: listed[name].State, Protocol: listed[name].ProtocolType}
			for id, item := range partitions {
				if item.Err != nil {
					continue
				}
				row.Partitions++
				if end, ok := ends.Lookup(topic, id); ok && end.Offset > item.Offset.At {
					row.Lag += end.Offset - item.Offset.At
				}
			}
			if detail, ok := described[name]; ok && detail.Err == nil {
				row.State = detail.State
				row.Members = len(detail.Members)
			}
			mutex.Lock()
			rows = append(rows, row)
			mutex.Unlock()
		}(name)
	}
	wait.Wait()

	sort.Slice(rows, func(i, j int) bool {
		if rows[i].Lag != rows[j].Lag {
			return rows[i].Lag > rows[j].Lag
		}
		return rows[i].Group < rows[j].Group
	})
	return map[string]any{
		"topic":     topic,
		"groups":    rows,
		"scanned":   len(names),
		"truncated": truncated,
	}, nil
}

func (a *kafkaConn) groupDetail(group string, params json.RawMessage) (map[string]any, error) {	if group == "" {
		return nil, errors.New("缺少消费组名称")
	}
	topicFilter := strAt(paramsMap(params), "topic")
	if err := a.ensureClient(); err != nil {
		return nil, err
	}
	ctx, cancel := a.ctx()
	defer cancel()

	var committed kadm.OffsetResponses
	if topicFilter != "" {
		offsets, err := a.admin.FetchOffsetsForTopics(ctx, group, topicFilter)
		if err != nil {
			return nil, err
		}
		committed = offsets
	} else {
		offsets, err := a.admin.FetchOffsets(ctx, group)
		if err != nil {
			return nil, err
		}
		committed = offsets
	}
	ends, err := a.admin.ListEndOffsets(ctx)
	if err != nil {
		return nil, err
	}

	type lagRow struct {
		Topic     string `json:"topic"`
		Partition int32  `json:"partition"`
		Committed int64  `json:"committed"`
		End       int64  `json:"end"`
		Lag       int64  `json:"lag"`
	}
	rows := make([]lagRow, 0, 128)
	var total int64
	for topic, partitions := range committed {
		for id, item := range partitions {
			if item.Err != nil {
				continue
			}
			row := lagRow{Topic: topic, Partition: id, Committed: item.Offset.At}
			if end, ok := ends.Lookup(topic, id); ok {
				row.End = end.Offset
				if row.End > row.Committed {
					row.Lag = row.End - row.Committed
				}
			}
			total += row.Lag
			rows = append(rows, row)
		}
	}
	sort.Slice(rows, func(i, j int) bool {
		if rows[i].Topic != rows[j].Topic {
			return rows[i].Topic < rows[j].Topic
		}
		return rows[i].Partition < rows[j].Partition
	})
	return map[string]any{"group": group, "rows": rows, "totalLag": total}, nil
}

// ---------------------------------------------------------------- helpers

func paramsMap(params json.RawMessage) map[string]any {
	var values map[string]any
	if err := json.Unmarshal(params, &values); err != nil {
		return map[string]any{}
	}
	return values
}

func mapAt(values map[string]any, key string) map[string]any {
	if values == nil {
		return nil
	}
	if nested, ok := values[key].(map[string]any); ok {
		return nested
	}
	return nil
}

func strAt(values map[string]any, key string) string {
	if values == nil {
		return ""
	}
	switch value := values[key].(type) {
	case string:
		return strings.TrimSpace(value)
	case float64:
		return strconv.FormatFloat(value, 'f', -1, 64)
	case json.Number:
		return value.String()
	}
	return ""
}

func boolAtAny(params json.RawMessage, key string) bool {
	return boolAt(paramsMap(params), key)
}

func boolAt(values map[string]any, key string) bool {
	if values == nil {
		return false
	}
	switch value := values[key].(type) {
	case bool:
		return value
	case string:
		return value == "true" || value == "1"
	}
	return false
}

func intAtAny(values map[string]any, key string, fallback int) int {
	if values == nil {
		return fallback
	}
	switch value := values[key].(type) {
	case float64:
		return int(value)
	case int:
		return value
	case string:
		if parsed, err := strconv.Atoi(strings.TrimSpace(value)); err == nil {
			return parsed
		}
	}
	return fallback
}

func firstPos(values ...int) int {
	for _, value := range values {
		if value > 0 {
			return value
		}
	}
	return 0
}

func firstNonEmpty(values ...string) string {
	for _, value := range values {
		if value != "" {
			return value
		}
	}
	return ""
}

// parseString reads a string from a nested path such as ("connection", "id").
func parseString(params json.RawMessage, path ...string) (string, bool) {
	var current any = paramsMap(params)
	for _, key := range path {
		nested, ok := current.(map[string]any)
		if !ok {
			return "", false
		}
		current, ok = nested[key]
		if !ok {
			return "", false
		}
	}
	value, ok := current.(string)
	return value, ok
}
