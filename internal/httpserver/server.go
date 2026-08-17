package httpserver

import (
	"context"
	"net/http"
	"strconv"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/redis/go-redis/v9"

	"github.com/willson369/realtime-guessing-platform/internal/betting"
	"github.com/willson369/realtime-guessing-platform/internal/checkin"
	"github.com/willson369/realtime-guessing-platform/internal/config"
	"github.com/willson369/realtime-guessing-platform/internal/danmaku"
	"github.com/willson369/realtime-guessing-platform/internal/gateway"
	"github.com/willson369/realtime-guessing-platform/internal/lottery"
	"github.com/willson369/realtime-guessing-platform/internal/mq"
	"github.com/willson369/realtime-guessing-platform/internal/ranking"
	"github.com/willson369/realtime-guessing-platform/internal/uv"
	"github.com/willson369/realtime-guessing-platform/internal/ws"
)

type Deps struct {
	Cfg     config.Config
	Redis   redis.Cmdable
	Broker  *mq.Broker
	Fanout  *mq.Fanout
	Hub     *ws.Hub
	Rank    *ranking.Store
	Checkin *checkin.Service
	UV      *uv.Service
	Lottery *lottery.Engine
	Betting *betting.Service
	Danmaku *danmaku.Service
	Idem    mq.IdempotencyStore
	Limiter *gateway.Limiter
	Breaker *gateway.Breaker
}

func New(d Deps) *gin.Engine {
	gin.SetMode(gin.ReleaseMode)
	r := gin.New()
	r.Use(gin.Recovery())

	r.GET("/health", func(c *gin.Context) {
		c.JSON(http.StatusOK, gin.H{
			"ok":      true,
			"kafka":   d.Cfg.KafkaEnabled,
			"breaker": d.Breaker.State().String(),
		})
	})

	r.GET("/ws", func(c *gin.Context) {
		d.Hub.ServeWS(c.Writer, c.Request)
	})

	api := r.Group("/api/v1")
	{
		api.POST("/bets", func(c *gin.Context) {
			var bet betting.Bet
			if err := c.ShouldBindJSON(&bet); err != nil {
				c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
				return
			}
			if err := d.Betting.Place(c.Request.Context(), bet); err != nil {
				if err == betting.ErrRateLimited {
					c.JSON(http.StatusTooManyRequests, gin.H{"error": err.Error()})
					return
				}
				c.JSON(http.StatusServiceUnavailable, gin.H{"error": err.Error()})
				return
			}
			c.JSON(http.StatusAccepted, gin.H{"queued": true, "betId": bet.BetID})
		})

		api.GET("/odds/:matchId", func(c *gin.Context) {
			c.JSON(http.StatusOK, d.Betting.Odds(c.Request.Context(), c.Param("matchId")))
		})

		api.POST("/danmaku", func(c *gin.Context) {
			var cm danmaku.Comment
			if err := c.ShouldBindJSON(&cm); err != nil {
				c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
				return
			}
			if err := d.Danmaku.Publish(c.Request.Context(), cm); err != nil {
				c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
				return
			}
			c.JSON(http.StatusAccepted, gin.H{"queued": true, "danmakuId": cm.DanmakuID})
		})

		api.POST("/rankings/:matchId/power", func(c *gin.Context) {
			var body struct {
				UserID string  `json:"userId"`
				Score  float64 `json:"score"`
			}
			if err := c.ShouldBindJSON(&body); err != nil {
				c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
				return
			}
			if err := d.Rank.SetPower(c.Request.Context(), c.Param("matchId"), body.UserID, body.Score); err != nil {
				c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
				return
			}
			c.JSON(http.StatusOK, gin.H{"ok": true})
		})

		api.GET("/rankings/:matchId/power", func(c *gin.Context) {
			n, _ := strconv.ParseInt(c.DefaultQuery("n", "10"), 10, 64)
			top, err := d.Rank.TopPower(c.Request.Context(), c.Param("matchId"), n)
			if err != nil {
				c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
				return
			}
			c.JSON(http.StatusOK, gin.H{"items": top})
		})

		api.GET("/rankings/:matchId/odds", func(c *gin.Context) {
			n, _ := strconv.ParseInt(c.DefaultQuery("n", "10"), 10, 64)
			top, err := d.Rank.TopOdds(c.Request.Context(), c.Param("matchId"), n)
			if err != nil {
				c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
				return
			}
			c.JSON(http.StatusOK, gin.H{"items": top})
		})

		api.POST("/checkin", func(c *gin.Context) {
			var body struct {
				UserID int64 `json:"userId"`
			}
			if err := c.ShouldBindJSON(&body); err != nil {
				c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
				return
			}
			already, err := d.Checkin.CheckIn(c.Request.Context(), body.UserID, time.Now())
			if err != nil {
				c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
				return
			}
			c.JSON(http.StatusOK, gin.H{"already": already})
		})

		api.GET("/uv/:roomId", func(c *gin.Context) {
			n, err := d.UV.Count(c.Request.Context(), c.Param("roomId"))
			if err != nil {
				c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
				return
			}
			c.JSON(http.StatusOK, gin.H{"uv": n})
		})

		api.POST("/lottery/activities", func(c *gin.Context) {
			var body struct {
				ID          string          `json:"id"`
				Name        string          `json:"name"`
				UserLimit   int64           `json:"userLimit"`
				DeviceLimit int64           `json:"deviceLimit"`
				Prizes      []lottery.Prize `json:"prizes"`
			}
			if err := c.ShouldBindJSON(&body); err != nil {
				c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
				return
			}
			if body.UserLimit == 0 {
				body.UserLimit = 3
			}
			if body.DeviceLimit == 0 {
				body.DeviceLimit = 3
			}
			act, err := d.Lottery.Create(c.Request.Context(), body.ID, body.Name, body.UserLimit, body.DeviceLimit, body.Prizes)
			if err != nil {
				c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
				return
			}
			c.JSON(http.StatusCreated, act)
		})

		api.GET("/lottery/activities/:id", func(c *gin.Context) {
			act, err := d.Lottery.PublicActivity(c.Request.Context(), c.Param("id"))
			if err != nil {
				c.JSON(http.StatusNotFound, gin.H{"error": err.Error()})
				return
			}
			c.JSON(http.StatusOK, act)
		})

		api.POST("/lottery/activities/:id/draw", func(c *gin.Context) {
			var body struct {
				PrizeID  string `json:"prizeId"`
				TicketID string `json:"ticketId"`
				UserID   string `json:"userId"`
				DeviceID string `json:"deviceId"`
			}
			if err := c.ShouldBindJSON(&body); err != nil {
				c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
				return
			}
			res, err := d.Lottery.Draw(c.Request.Context(), c.Param("id"), body.PrizeID, lottery.Ticket{
				TicketID: body.TicketID, UserID: body.UserID, DeviceID: body.DeviceID,
			})
			if err != nil {
				c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
				return
			}
			c.JSON(http.StatusOK, res)
		})

		api.POST("/lottery/activities/:id/reveal", func(c *gin.Context) {
			act, err := d.Lottery.Reveal(c.Request.Context(), c.Param("id"))
			if err != nil {
				c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
				return
			}
			c.JSON(http.StatusOK, act)
		})

		api.POST("/lottery/activities/:id/recompute", func(c *gin.Context) {
			var body struct {
				PrizeID string           `json:"prizeId"`
				Tickets []lottery.Ticket `json:"tickets"`
			}
			if err := c.ShouldBindJSON(&body); err != nil {
				c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
				return
			}
			out, err := d.Lottery.Recompute(c.Request.Context(), c.Param("id"), body.Tickets, body.PrizeID)
			if err != nil {
				c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
				return
			}
			c.JSON(http.StatusOK, gin.H{"results": out})
		})

		api.GET("/lottery/activities/:id/reconcile", func(c *gin.Context) {
			rec, err := d.Lottery.ReconcileInventory(c.Request.Context(), c.Param("id"))
			if err != nil {
				c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
				return
			}
			c.JSON(http.StatusOK, rec)
		})

		api.POST("/lottery/activities/:id/blacklist", func(c *gin.Context) {
			var body struct {
				Subject string `json:"subject"`
			}
			if err := c.ShouldBindJSON(&body); err != nil {
				c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
				return
			}
			if err := d.Lottery.Blacklist(c.Request.Context(), c.Param("id"), body.Subject); err != nil {
				c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
				return
			}
			c.JSON(http.StatusOK, gin.H{"ok": true})
		})
	}

	admin := r.Group("/admin")
	{
		admin.POST("/rankings/recover", func(c *gin.Context) {
			if err := d.Rank.RecoverAfterFailover(c.Request.Context()); err != nil {
				c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
				return
			}
			c.JSON(http.StatusOK, gin.H{"ok": true, "journal": d.Rank.JournalChecksum()})
		})
		admin.GET("/mq/stats", func(c *gin.Context) {
			c.JSON(http.StatusOK, d.Broker.Stats())
		})
		admin.GET("/mq/dlq", func(c *gin.Context) {
			c.JSON(http.StatusOK, gin.H{"items": d.Broker.Messages(mq.TopicDLQ)})
		})
		admin.POST("/mq/dlq/replay", func(c *gin.Context) {
			n, err := d.Broker.ReplayDLQ(c.Request.Context(), d.Fanout.Bets)
			if err != nil {
				c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
				return
			}
			c.JSON(http.StatusOK, gin.H{"replayed": n})
		})
	}

	return r
}

func StartWorkers(ctx context.Context, d Deps) {
	betC := mq.NewConsumer(d.Broker, mq.TopicBets, d.Betting.HandleMQ, d.Idem, d.Fanout.DLQ)
	danC := mq.NewConsumer(d.Broker, mq.TopicDanmaku, d.Danmaku.HandleMQ, d.Idem, d.Fanout.DLQ)
	go func() { _ = betC.Run(ctx) }()
	go func() { _ = danC.Run(ctx) }()
}
