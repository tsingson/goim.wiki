# goim 原架构说明


### 1. 原始构设计
  原图在这里
![original architecture](https://raw.githubusercontent.com/Terry-Mao/goim/master/docs/arch.png)

  我重绘了这张图, 把各网元, 及外部网元关系标示完整一些
> 注意:
>
> 1. comet / job / logic 支持多实例部署, 这是 goim 分布式架构设计的精粹
>
> 2. goim 采用 [bilibili/discovery](https://github.com/bilibili/discovery) 实现注册/发布, 从而实现分布式路由与动态调度, 相关细节参看 [bilibili/discovery](https://github.com/bilibili/discovery) 文档, 以及 [Netflix/eureka](https://github.com/Netflix/eureka) 原始设计文档
>
> 3. 配置 discovery 时, 注意 region / zone / env 的相互匹配对应关系

 ![original architecture](https://github.com/tsingson/goim/blob/master/docs/goim-architecture-0.png)

### 2. 架构细节(内部逻辑组件与接口关系)
请注意各逻辑网元的连接线, 箭头标示了数据/信令的流向

 ![architecture degail ( original )](https://github.com/tsingson/goim/blob/master/docs/goim-architecture-1.png)


### 3. 如何定制扩展

![architecture degail ( original )](https://github.com/tsingson/goim/blob/master/docs/goim-architecture-2.png)



#### 1. 即时消息的存储钩子
源码在文件 /internal/logic/dao/kafka.go 中

> 请注意:
> 
> 下面的源码标记出处在 [https://github.com/Terry-Mao/goim](https://github.com/Terry-Mao/goim) 
>
> 与我的 repo [https://github.com/tsingson/goim](https://github.com/tsingson/goim) 并不相同!!!
> 
> 我的代码中, 已经消息队列接口抽象出来

```
// PushMsg push a message to databus.
func (d *Dao) PushMsg(c context.Context, op int32, server string, keys []string, msg []byte) (err error) {
	pushMsg := &pb.PushMsg{
		Type:      pb.PushMsg_PUSH,
		Operation: op,
		Server:    server,
		Keys:      keys,
		Msg:       msg,
	}

        //
        // 即时消息存储扩展 HOOKS:
        // 在这里增加即时消息存储扩展
        // 如果需要只存储离线消息, 可以先检查当前用户是否在线, 依据用户在线情况处理存储 
        //

	b, err := proto.Marshal(pushMsg)
	if err != nil {
		return
	}
	m := &sarama.ProducerMessage{
		Key:   sarama.StringEncoder(keys[0]),
		Topic: d.c.Kafka.Topic,
		Value: sarama.ByteEncoder(b),
	}
	if _, _, err = d.kafkaPub.SendMessage(m); err != nil {
		log.Errorf("PushMsg.send(push pushMsg:%v) error(%v)", pushMsg, err)
	}
	return
}
```

#### 2. 用户管理与会话管理
源码在 /internal/logic/conn.go

> 请注意:
> 
> 下面的源码标记出处在 [https://github.com/Terry-Mao/goim](https://github.com/Terry-Mao/goim) 
>
> 与我的 repo [https://github.com/tsingson/goim](https://github.com/tsingson/goim) 并不相同!!!
> 
> 我的代码中, 已经消息队列接口抽象出来

```

// Connect connected a conn.
func (l *Logic) Connect(c context.Context, server, cookie string, token []byte) (mid int64, key, roomID string, accepts []int32, hb int64, err error) {
	var params struct {
		Mid      int64   `json:"mid"`
		Key      string  `json:"key"`
		RoomID   string  `json:"room_id"`
		Platform string  `json:"platform"`
		Accepts  []int32 `json:"accepts"`
	}
	if err = json.Unmarshal(token, &params); err != nil {
		log.Errorf("json.Unmarshal(%s) error(%v)", token, err)
		return
	}
	mid = params.Mid
	roomID = params.RoomID
	accepts = params.Accepts
	hb = int64(l.c.Node.Heartbeat) * int64(l.c.Node.HeartbeatMax)
	// 
        //  用户管理 HOOKS
        //  这里增加用户管理逻辑代码, 比如:
        //  1. 调用用户管理模块( 比如 UMS)  检查 mid ( 会员ID / 用户 ID ) 是否存在
        //  2. 检查用户与 room 的权限关系
        //
        // 补充: 一般来说, goim 就作为一个即时消息服务, 用户注册/用户认证等业务应该由 goim 以外的网元或子系统完成
        // 这里的 HOOKS 只要提供一个与用户管理子系统/会话管理子系统的相应接口调用就可以了
        //


        // 会话管理 HOOKS
        // key 是会话ID ( session ID) , 在这里增加会话管理逻辑代码, 比如:
        // 1. 检查会话 ID 是否合法
        // 2. 如果不合法, 为授权用户创建会活ID
        //  
       // 下面这个 if 代码段, 是一个简化掉的例子: 
	if key = params.Key; key == "" {

		keyUuid, _ := uuid.NewV4()
		key = keyUuid.String()
	}

	// 这里是保存用户会话
	if err = l.dao.AddMapping(c, mid, key, server); err != nil {
		log.Errorf("l.dao.AddMapping(%d,%s,%s) error(%v)", mid, key, server, err)
		return
	}
	//
	log.Infof("conn connected key:%s server:%s mid:%d token:%s", key, server, mid, token)
	return
}
```


由 [tsingson](https://github.com/tsingson) 写于中国深圳, 2019/04/21

