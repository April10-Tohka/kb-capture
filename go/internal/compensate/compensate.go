// Package compensate — 同步补偿扫描器。
//
// 设计(见 docs/architecture.md §3): Python 主流程写完笔记后会尝试推飞书 Wiki(D) 与
// 写 Obsidian(E), 并把 notes.sync_feishu_status / sync_obsidian_status 写为 success/failed。
// 若任一侧失败(status='failed'), 由本服务定期扫描这些笔记, 投递 article.sync 事件给
// Python 重新推送(读 Postgres 里的 markdown 重调飞书/Obsidian API)。
//
// 关键边界: Go 绝不直接调飞书 API / 写 Obsidian —— 本服务只发事件, 真正写入永远是 Python 的活。
//
// 顺序: 先发布 Kafka, 再翻 failed->pending。若发布成功但翻状态前崩溃, 下个 tick 会重发
// (重推是幂等的), 不会丢任务。
package compensate

import (
	"context"
	"encoding/json"
	"log/slog"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"kb-capture/internal/kafka"
	"kb-capture/internal/repo"
)

// SyncEvent 是补偿任务投递到 article.sync 的载荷。
// Python 消费后按 ReSyncFeishu / ReSyncObsidian 重新推送飞书 Wiki / Obsidian, 并回写对应 status。
type SyncEvent struct {
	NoteID         string `json:"note_id"`
	ReSyncFeishu   bool   `json:"re_sync_feishu"`
	ReSyncObsidian bool   `json:"re_sync_obsidian"`
}

// Service 周期性扫描 notes 中 sync_*_status='failed' 的记录, 投递 article.sync 事件,
// 再把对应 status 翻回 pending(failed->pending), 交由 Python 重新推送。
type Service struct {
	pool      *pgxpool.Pool
	q         *repo.Queries
	producer  *kafka.Producer // 绑定 article.sync
	batchSize int
	interval  time.Duration
}

// New 构造补偿服务。producer 应绑定 kafka.TopicArticleSync。
func New(pool *pgxpool.Pool, producer *kafka.Producer, batchSize int, interval time.Duration) *Service {
	return &Service{
		pool:      pool,
		q:         repo.New(pool),
		producer:  producer,
		batchSize: batchSize,
		interval:  interval,
	}
}

// Run 阻塞运行, 直到 ctx 取消。由调用方在独立 goroutine 中启动。
func (s *Service) Run(ctx context.Context) {
	slog.Info("compensator started", "interval", s.interval, "batch", s.batchSize)
	ticker := time.NewTicker(s.interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			slog.Info("compensator stopped")
			return
		case <-ticker.C:
			s.tick(ctx)
		}
	}
}

func (s *Service) tick(ctx context.Context) {
	rows, err := s.q.ListSyncFailedNotes(ctx, int32(s.batchSize))
	if err != nil {
		slog.Error("compensator list failed notes", "err", err)
		return
	}
	if len(rows) == 0 {
		return
	}
	for _, n := range rows {
		ev := syncEventFor(n.SyncFeishuStatus, n.SyncObsidianStatus)
		ev.NoteID = n.ID.String()
		val, err := json.Marshal(ev)
		if err != nil {
			slog.Error("compensator marshal event", "note_id", n.ID, "err", err)
			continue
		}
		// key 用 note_id(一个 note 对应一条任务 / 一个 url)。
		if err := s.producer.Publish(ctx, n.ID.String(), val); err != nil {
			slog.Error("compensator publish failed", "note_id", n.ID, "err", err)
			continue
		}
		if err := s.q.ResetFailedSync(ctx, n.ID); err != nil {
			slog.Error("compensator reset status failed", "note_id", n.ID, "err", err)
			continue
		}
		slog.Info("compensator enqueued sync", "note_id", n.ID,
			"feishu", ev.ReSyncFeishu, "obsidian", ev.ReSyncObsidian)
	}
}

// syncEventFor 纯函数: 把两个同步状态翻译成需要重推哪些目标。便于单测, 不依赖 DB。
func syncEventFor(feishu, obsidian repo.SyncStatus) SyncEvent {
	return SyncEvent{
		ReSyncFeishu:   feishu == repo.SyncStatusFailed,
		ReSyncObsidian: obsidian == repo.SyncStatusFailed,
	}
}
