## troubleshooting 线上故障解决:

#### 1.控制shuffle reduce 端缓存大小来避免OOM

	map端的task时不断的输出数据, 数据量可能很大, 但是, reduce端的task, 并不是等到mao端将task将属于自己的那份数据全部写入到磁盘中,再去拉取. 
	而是map端写一点数据, reduce端task就会拉取一小部分数据, 立即进行后续的聚合, 算子应用等.
	
	每次reduce能后拉取多少数据, 就由buffer来决定. 因为每次拉取过来的数据都是先存放到buffer(reduce端的缓冲区, 默认48M)中, 然后才用后面executor分配的堆内存占比(0.2), hashmap去进行后续的操作.
	
	问题来源:
		reduce的buffer 可能会出现默认时48M, 也许大多数时候, reduce端task一边拉取数据, 一边计算, 一般不会拉满48M. 大多数时候也许不会出现问题.
		但是有些时候, map端的数据量很大, 然后写出的速度特别快, reduce端的task, 在拉取数据时候, 全部达到自己缓冲区的最大值(48M), 这个时候,在加上reduce端执行聚合函数的代码, 可能会创建大量对象, 有可能内存就不足了, 出现reduce端的OOM.
	
	解决方式:
		针对上述的问题, 就应该减少reduce端task的缓冲区大小. 宁愿多拉取几次, 但是每次拉取到reduce端的数据就比较少, 就不容易出现OOM的问题. (比如调节成12M)
		典型的以性能换执行的思路. 这个时候只能牺牲性能.
		
	reduce端缓冲大小的另外一面, 关于性能调优的一面:
		假如, map端的数据量不是很大, 然后spark作业的资源也很充足, 可以尝试区增加reduce端的缓冲区的大小, 这样每次reduce端可以拉取的数据量就会变大, 拉取的次数据减少了, 可以减少磁盘io和网络传输.
		
	调节参数:
		spark.reducer.maxSizelnFlight 默认48M
		new SparkConf().set("spark.reducer.maxSizeInFlight","24")

#### 2.JVM GC导致的shuffle文件拉取失败

		首先, executor是一个JVM进程, 可能会因为内存不足, 执行GC, 一旦发生GC就会导致executor内, 所有的线程全部停止工作, 比如BlockManager, 基于netty的网络通信.
		如果下一个stage的task去拉取这个executor中对应的数据, 结果这个executor正在GC, 导致数据拉取不到, 就可能会报shuffle file not found, 但是下一个stage可能重新提交task后, 就能拉取到了, 因为GC结束了.
	所以这个问题并不是一定会出现, 只是偶尔会出现.
	
	解决方式可以设置一下的参数:
		spark.shuffle.io.maxRetries 3 : 表示task在拉取shuffle文件时, 如果没有拉取到(就会失败), 最多重复拉取的次数 默认是 3次
		spark.shuffle.io.retryWait 5s : 每一次重试拉取文件的时间间隔默认是 5s
	
	默认如果task第一次拉取数据失败, 就会反复重试拉取3次, 每次间隔5s, 如果还没有拉取到, 就会报 shuffle file not found.
	
	可以进行预备性的参数调节, 保证task一定可以拉取到对应的数据, 比如设置
		spark.shuffle.io.maxRetries 60
		spark.shuffle.io.retryWait 60s
		
		new SparkConf().set("spark.shuffle.io.maxRetries","60")
		new SparkConf().set("spark.shuffle.io.retryWait","60")
	
	查看日志的方式: 使用client方式, 比如 使用 yarn client模式, 这样, 就能在本地看到spark运行的日志了.

#### 3.yarn队列资源不足导致application直接失败

```
现象:    
     如果是基于yarn来提交spark, 比如 yarn-cluster或者yarn-client. 可以指定提交到Hadoop队列上, 每个队列都是可以有自己的资源.   
 
 1. yarn发现资源不足, spark作业并没有等待资源的分配, 就直接fail了    
 2. yarn发现资源不足, spark作业就一直等待, 知道其他资源释放.   
 
如果是第一中情况的话:    

 1. 可以在J2EE(spark作业有J2EE平台触发)限制, 一次只能提交一个spark作业.   
 2. 可以采用一些简单的调度方式.
```

#### 4.各种序列化导致的错误

	一般的现象:
		使用client模式去提交spark作业, 观察本地日志, 如果发现出现了类似 Serializable, Serialize等字眼, 就输入序列化导致的问题.
		
	序列化报错要注意的点:
	
		1.如果算子函数中, 使用了外部的自定义的类型的变量, 那么这个自定义类型就必须实现序列化.
		2.如果自定义的类型, 作为RDD的元素类型, 那么自定义的类型也必须实现序列化
		3.不能在上述两种情况下,去使用一些第三方的, 不支持序列化的类型.

#### 5.算子函数返回NULL导致的问题

	在算子函数中直接返回 NULL的话, 会报 scala.Math(NULL)
	如果有些时候不需要返回值的话, 可以返回一个特殊的值, 比如"***", 然后在对得到的RDD 执行filter算子.

#### 6.yarn-client模式导致的网卡流量激增的问题

	yarn-client模式提交的原理:
		
		Driver: 写的spark程序会达成jar包, 用spark-submit提交. jar包中的一个main类, 通过JVM命令启动起来, 这个Jvm进程就是Driver.
		Driver启动起来后, 会向 yarn申请启动 applicationMaster, yarn的resourceManager会尝试通知某一个NodeManager上去启动applicationMaster(executorLauncher), 在yarn模式下 application的注册(executor的申请) 和 task的调度是分离开的, 在standalone模式下是由driver负责ApplicationMaster负责executor的申请, 申请到的executor启动后会反向注册到driver上, 等driver接受到属于自己的executor进行的注册后, 就可以去进行spark作业代码的执行了, 会一行一行的执行, 执行到某个action, 就会触发一个job, 然后DAGscheduler会叫job划分为一个一个的stage, 为每个stage都创建指定数量的task, taskscheduler将每个stage的task分配到各自的executor上.最后task就会去执行算子函数.
			
	yarn-client可能会产生的问题:	
		
		使用spark-submit脚本提交, 这种模式下, 会在本地启动 Driver, 而且driver是全权负责所有任务的调度, 也就是说要跟yarn集群上的多个executor进行频繁的通信(比如task的启动消息, task的执行统计消息, task的运行状态, shuffle的输出结果等)
			
		在整个spark运行的生命周期内, 会频繁的去进行和executor进行通信,调度, 所有这些都是从本地机器发送和接受, 这个时候, 本地的机器的网络通信负载时非常高的,就导致本地机器的网卡流量激增的问题!
		本地机器的网卡流量激增会导致单个机器出现耗费大量网络带宽等资源, 影响机器的正常使用.
		
	解决方式:
		
		是用 yarn-client 通常只会使用在测试的环境中使用, 因为测试行为只是偶尔的, 不会长时间连续的提交.
		在生产环境中需要使用 yarn-cluster模式.

#### 7.yarn-clster模式的JVM内存溢出无法执行

		有些时候, spark作业中包含了 sparkSQL, 可能会出现, 在yarn-client模式下可以正常运行, 但是在yarn-clster模式下无法提交运行, 会报 Jvm 的PermGen(永久代)内存溢出OOM.
	
		yarn-client模式下, spark使用的jvm 的PermGen的配置时本地的spark-class文件(spark客服端时默认有配置的), JVM 的永久代大小默认是128m,但是在yarn-clster模式下, driver是运行在yarn集群的某个节点上, 使用的没有经过配置的默认配置(久代大小默认是82m).
	
		sparkSQL内部要进行非常复杂的SQL的语义解析, 语法树的转换等, 非常复杂,很可能会导致性能内存的消耗, 可能会对permGen永久代的占用比较大.
	
	此时如果可以永久代的占有需求超过了82m, 就会出错.
	
	解决方式: 
		可以在yarn-cluster模式下, 设置器永久代大一些
		
		在spark-submit中设置
		--conf spark.driver.extraJavaOptions="-XX:PermSize-128M -XX:MaxPermSize=256M"
		设置driver永久代大小, 默认128M, 最大256M.

#### 8.错误的持久化方式和checkpoint的使用

	错误的使用方式:
		
		rdd, 对其进行持久化, 比如
		rdd.cache()
		rdd.count()
		rdd.take()
	上述的方式不会生效, 而且实际上会报错: file not found 的错误.
	
	正确的方式:
	
		val newRdd = rdd.cache()
		newRdd.count()
		newRdd.take()
		
	checkpoint:
	
		对rdd进行持久化, 大多数情况下都会正常工作, 但是, 有时也会出现意外, 比如缓存的数据莫名其妙的丢了.
		
		当出现数据丢失后, 就会发现某个partition找不到, 就只能重新对这个partition重新计算, 并缓存, 如果这个partition是经过shuffle的话, 也就是具有很多的父RDD, 
		这个时候就可以对这个rdd进行checkpoint, 就会将rdd的数据, 持久化到容错的文件系统上(比如hdfs), 这个时候如果发现数据丢失,就会优先到hdfs上读取.
		
	checkpoint原理:
		
		1.在代码中, 用sparkContext, 设置一个checkpoint目录, 可以是一个容错文件系统(hdfs)
		2.在代码中, 对需要进行checkpoint的rdd, 执行rdd.checkpoint();
		3.RDDCheckpointData(spark内部API), 接管rdd, 会将其标记为marked for checkpoint, 准备进行checkpoint
		4.在job运行完, 会调用一个finalRDD.doCheckPoint()方法, 顺着rdd lineage, 回溯扫描, 发现有标记的等待checkpoint的rdd, 就进行二次标记, inProgressCheckpoint, 正在接受checkpoint操作
		5.job执行完了以后, 就会启动一个内部的新的job, 去将标记为inProgressCheckpoint的rdd的数据, 写入到hdfs中(如果rdd是cache过的, 就会从内存中写入到hdfs中, 如果没有, 就重新计算)
		6.将checkpoint过的rdd之前依赖的rdd, 改成一个CheckpointRdd*, 强制改变rdd的lineage, 后面如果rdd的cache数据获取失败, 直接通过它的上游的checkpointRDD, 去hdfs上获取.
		
	具体的使用:
		1. SparkContext 设置checkpoint目录 : sc.checkpointFile("hdfs://");
		2. rdd.checkpoint();
