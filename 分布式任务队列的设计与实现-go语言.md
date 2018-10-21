## 前言

### 初衷

业务需求，需要一个消息发送的系统，共其他部分通过开放 api 的方式给用户推送消息。

之前在别的项目也有过类似的需求，解决方案无非是自己实现一套任务队列服务或使用第三方（如腾讯云的 mq）服务。该业务的使用频率并不高，个人认为无需接第三方服务，自己实现完全足够需求，而且也是对自己的一次锻炼机会。

### 目标

抛开业务需求来讲，此功能的主要目标是设计并实现一套可配置，兼容性较高的任务队列框架。并且支持分布式产生消息和消费消息，在此基础上支持单机内二级任务队列的实现。支持生产者-消费者之间支持n对m 的关系。

## 设计

功能用 go 语言代码实现，所以讲解时也以 go 源码为实例讲。

### 生产者-队列

```go

// JobQueue - 扮演生产者消费者模式中生产者，提供消息的添加和删除、worker 注册等功能
type JobQueue interface {
	Pop() (*model.Job, bool)   // pop job from job pool
	Push(job *model.Job) error // push job to job pool

	Sleep()   // sleep between every job,任务轮询间隔
	RegisterWorker(prefix string, wg *sync.WaitGroup, handle workerHandler) JobWorker // register new worker

	UpdateJob(job *model.Job) error // update job,更新任务信息
}

type workerHandler func(job *model.Job) error
```

**model.go**

```go
package model

type Job struct {
	Id              bson.ObjectId `bson:"_id"`
	TaskName        string        `bson:"taskName"`
	IsDelay         bool          `bson:"isDelay"` // 延迟任务
	Delay           int64         `bson:"delay"` // 延迟时间,单位为秒
	CreatedAt       int64         `bson:"createdAt"`
	UpdatedAt       int64         `bson:"updatedAt"`
	// 除了以上基本字段外会根据实际业务逻辑添加需要的字段
}
```

生产者对外提供主要这五个方法， 分别是 Pop(), Push(), Sleep(), RegisterWorker(),和 UpdateJob().

**Pop()**

该方法是为所有的 worker 服务，将从任务队列头部拿到一条 Job,供 worker 消费。

**Push()**

该方法将一条新的 job 添加到任务队列中。

**Sleep()**

添加该方法的目的是为了控制消息队列的轮询频率。

**RegisterWorker()**

顾名思义，该方法是为当前队列注册一个新的worker，返回的 JobWorker 为消费者实例。

**UpdateJob()**

该方法在 worker 执行完一条任务后执行，用户更新任务状态。



### 消费者-worker

```go

// JobWorker - 扮演生产者消费者模式中消费者，消费 job
type JobWorker interface {
	Start() // worker start work
	Stop()  // stop the work
}

```

消费者的设计较为简单，只提供开始和停止 worker 的方法

**Start()**

开始轮询其被注册的任务队列，被分配到任务就执行其 workerHandler()

**Stop()**

停止当前 worker 的工作，并不会立即中断其操作，而是在其处理完当前的任务进入下次轮询的时候停止。

## 实现

### 生产者的实现

#### 定义

```go

// Queue - 实现 JobQueue，并支持多级别队列和轮询时间
type Queue struct {
	mongoConn *mgo.Collection // 持久化的任务存储
	memPool   stacks.Stack    // 内存队列，可用于单机器队列
	redisConn *db.RedisDB     // redis 队列，分布式

	isUseMemoryPool bool        // 是否启用内存任务队列
	lock            *sync.Mutex // 内存队列锁

	isMaster  bool          // 是否为 master 服务，master 服务会维护任务队列
	queueName string        // 任务队列名称
	interval  time.Duration // 轮询间隔
}

// NewQueue - 创建新的任务队列
func NewQueue(mongoConn *mgo.Collection, redisConn *db.RedisDB, pool stacks.Stack, key, serverParam string, interval time.Duration) *Queue {
	q := &Queue{
		mongoConn: mongoConn,
		redisConn: redisConn,
		memPool:   pool,
		queueName: key,
		interval:  interval,
		lock:      new(sync.Mutex),
		isMaster:  serverParam == "master",
	}

	// 分布式部署，单台机器维护总队列
	if q.isMaster {
		go q.reloadJobs()
	}

	return q
}
```



**stacks.Stack**

```go
package stacks

// Stack interface that all stacks implement
type Stack interface {
	Push(value interface{})
	Pop() (value interface{}, ok bool)
	Peek() (value interface{}, ok bool) // 只取值，不从栈中删除

	Empty() bool
	Size() int
	Clear()
	Values() []interface{}
}

```



`Queue` 会实现 JobQueue interface 方法的所有方法且可以类型转换成 JobQueue。

- Queue
  - mongoConn 为 MongoDB 的数据库连接实例，用于持久化任务信息
  - memPool 为内存任务栈，用于管理单机器的队列
  - redisConn 为 redis 连接实例，用于分布式服务提供任务队列的增删改查
  - isUseMemoryPool 为内存任务队列栈的开关，即在分布式部署中的单台机器上可以选择使用或不使用内存任务栈
  - lock 内存任务的读写锁
  - isMaster 为识别当前任务队列是否为主服务，主服务不仅仅要提供 Pop() 的方法，还要维护持久的任务迁到 redis 上的队列上，所以分布式部署时只能有一个 master 机器，否则任务会重复处理或丢失。
  - queueName 用于日志等
  - interval 为轮询间隔，可以设置为0.



#### 方法实现

```go

func (q *Queue) Pop() (j *model.Job, ok bool) {
	//if q.isUseMemoryPool {
	//q.lock.Lock()
	//defer q.lock.Unlock()
	//	val, found := q.memPool.Pop()
	//	// do something
	//	if found {
	//		j = val.(*model.Job)
	//	}
	//	return j, found
	//}

	return q.popFromRedis()
}

func (q *Queue) Push(j *model.Job) error {
	j.Id = bson.NewObjectId()
	j.CreatedAt = time.Now().Unix()
	if err := q.mongoConn.Insert(j); err != nil {
		return err
	}

	// 是否用内存队列
	//if q.isUseMemoryPool {
	//	q.lock.Lock()
	//	q.memPool.Push(j)
	//	q.lock.Unlock()
	//	return
	//}

	return q.setJobToRedisSet(j)
}

func (q *Queue) Sleep() {
	if q.interval == 0 {
		return
	}

	time.Sleep(q.interval)
}

func (q *Queue) RegisterWorker(prefix string, wg *sync.WaitGroup, handler workerHandler) JobWorker {
	log.Println("create worker:", prefix)
	return &Worker{
		logPrefix: prefix,
		queue:     q,
		quit:      make(chan bool, 0),
		handler:   handler,
		wg:        wg,
	}
}


func (q *Queue) UpdateJob(job *model.Job) error {
	job.UpdatedAt = time.Now().UnixNano()
	return q.mongoConn.UpdateId(job.Id, job)
}
```



**redis 操作**

```go

/*
 * 任务队列在 redis 中的缓存
 */

const (
	redisZsetKey = "queue:%s:zset"
	redisListKey = "queue:%s:list"
)

// redisZsetKey - 生成有序集合 key
func (q *Queue) redisZsetKey() string {
	return fmt.Sprintf(redisZsetKey, q.queueName)
}

// redisListKey - 生成 list key
func (q *Queue) redisListKey() string {
	return fmt.Sprintf(redisListKey, q.queueName)
}

// getExpireJobIds - 获取可执行的任务(包括延迟任务到期的任务)
func (q *Queue) getExpireJobIds() (ids []string, err error) {
	now := time.Now().UnixNano() / 1e6
	err = q.redisConn.ZRangeByScore(q.redisZsetKey(), 0, now, &ids)

	return
}

// setJobToRedisSet - 添加任务到有序集合
func (q *Queue) setJobToRedisSet(job *model.Job) error {
    return q.redisConn.ZAdd(q.redisZsetKey(), time.Now().Add(job.Deley * time.Second).UnixNano()/1e6, job.Id.Hex())
}

// pop job from redis job list
func (q *Queue) popFromRedis() (job *model.Job, ok bool) {
	id, err := q.redisConn.Rpop(q.redisListKey())
	if err != nil {
		return
	}

	job = new(model.Job)
	if err = q.mongoConn.FindId(bson.ObjectIdHex(id)).One(job); err != nil {
		log.Println("mongo err:", err.Error())
		job = nil
		return
	}

	ok = true
	return
}

// 主线程初始化 redis 消息队列
// 轮询有序集合，并将得到该处理的任务，添加到 redis 中的 list 队列
func (q *Queue) reloadJobs() error {
	for {
		ids, err := q.getExpireJobIds()
		if err != nil {
			log.Println(err)
			panic(err)
		}

		if len(ids) == 0 {
			time.Sleep(50 * time.Millisecond)
			continue
		}

		if err = q.pushExpiredJobsToRedisList(ids); err != nil {
			panic(err)
		}
	}
}

// pushExpiredJobsToRedisList - 将 keys (即任务 id)从有序集合到删除并添加到 redis list 中，供 worker 取并处理
func (q *Queue) pushExpiredJobsToRedisList(keys []string) (err error) {
	conn := q.redisConn.Option.Pool.Get()
	defer conn.Close()

	defer func() {
		if err != nil {
			conn.Do("DISCARD")
		}
	}()

	setArgs := []interface{}{q.redisZsetKey()}
	listArgs := []interface{}{q.redisListKey()}
	for _, key := range keys {
		setArgs = append(setArgs, key)
		listArgs = append(listArgs, key)
	}

	if err = conn.Send("MULTI"); err != nil {
		return
	}

	if err = conn.Send("ZREM", setArgs...); err != nil {
		return
	}

	if err = conn.Send("LPUSH", listArgs...); err != nil {
		return
	}

	if _, err = conn.Do("EXEC"); err != nil {
		return
	}

	return
}
```

**说明：**

`Queue` 实现的`JobQueue` 的方法，用到了不同的数据库操作，和内存队列。其中添加任务时，会往持久化数据库(MongoDB)中和任务有序集合（执行时间为其 score）添加。在 master机器上起一个新的 goroutine 轮询有序集合，并将得到的到期（需要执行）的任务从有序集合中拿出并添加到 redis list 尾部。`Pop()` 方法则会每次从 redis list 头部取任务。



### 消费者的实现

#### 定义

```go

type Worker struct {
	logPrefix string
	quit      chan bool
	wg        *sync.WaitGroup
	queue     JobQueue
	handler   workerHandler
	status    int // status of worker
}

```

- **worker**
  - logPrefix - worker 日志前缀
  - quit - 退出信号
  - wg - sync.WaitGroup, 用于控制 goroutine 数量
  - queue - 所属任务队列
  - handler 为处理函数
  - status - worker 状态，当前只有两个状态



#### 方法实现

```go

// Start - start work for queue
func (w *Worker) Start() {
	w.wg.Add(1)
	w.status = 1
	for {
		w.queue.Sleep()
		select {
		case <-w.quit:
			return
		default:
			j, ok := w.queue.Pop()
			if !ok {
                // 防止 redis 操作 qps 过高，在取不到新的任务时，适当 sleep，可根据实际情况选择用或不用该段。
				time.Sleep(10 * time.Millisecond)
				continue
			}

			log.Printf("[%s] handle \n", w.logPrefix)
			if err := w.handler(j); err != nil {
				j.ErrMsg = err.Error()
				j.Status = model.JobStatusFail
				log.Println(w.queue.UpdateJob(j))
			}

			log.Println("update job:", j.Id.Hex())
			j.Status = model.JobStatusDone
			if err := w.queue.UpdateJob(j); err != nil {
				log.Println("update err:", err)
			}
		}
	}
}

// Stop - stop working
func (w *Worker) Stop() {
	w.status = 2
	w.quit <- true
}
```



### 使用

目前为止，我们的分布式任务队列基本成型，下面用一个简单的例子，说明如何使用。

```go
import (
	"queue"
    "stack"
    "db"
    
	"gopkg.in/mgo.v2"
)

type MailService struct {
    queue queque.JobQueue
    jobCollection *mgo.Collection
    redis *db.RedisDB
}

var (
	workers []queque.JobWorker
)

func NewMailService(args ...interface{}) *MailService{
    // todo:init mail service
   return &MailService
}

func (s *MailService) InitQueue(serverParam string) error {
	newStack := stack.New()
	s.queue = queue.NewQueue(s.jobCollection, s.redis, newStack, "mail", serverParam, time.Millisecond*40)
	wg := new(sync.WaitGroup)

	// 4 worker
	for i := 0; i < 4; i++ {
		w := s.queue.RegisterWorker(fmt.Sprintf("worker%d", i), wg, mailWorkerHandler)
		go w.Start()
		workers = append(workers, w)
	}
    
    // 每隔1秒添加一条延迟任务
    go func() {
        for {
            time.Sleep(time.Second*1)        
            j := &model.Job{
                Id:bson.NewObjectId(),
                IsDelay:true,
                Delay:100*time.Millisecond,
            }

            s.queue.Push(j)
        }
    }

	return nil
}

// type workerHandler func(job *model.Job) error
// worker 处理函数，可以根据实际业务实现
func mailWorkerHandler(job *model.Job) error {
    log.Println(job.Id.Hex())
	return nil
}

```

到此为止，使用队列的代码部分也已完成。

## 优化

