### spark作业性能调优:

##### 调优大致分类: 	

​	--常规的性能调优: 分配资源, 并行度, RDD架构, 缓存...
	--JVM调优, 广播大变量: JVM相关参数, 通常情况下, JVM不会造成严重的性能问题, 但是在troubeshooting中, 却很重要. JVM造成spark作业运行报错, 导致OOM.
	--shuffle调优: spark在执行时, 执行groupbykey, reducebykey等shuffle操作时, shuffle调优非常重要.只要spark作业运行中涉及到shuffle操作, shuffle操作的性能消耗要占到作业的50%-90%.
	--spark操作调优(spark算子调优): groupbykey, countbykey, aggregatebykey等重构实现, 使用foreachPartition代替等.

#### 1.分配更多资源

```
/usr/local/spark/bin/spark-submit\
--class cn.spark.sparktest.core.wordcount \
--num-executors 3 \  // 配置 executor 的数量
--driver-memory 100m \   //配置 driver 的内存
--executor-memory 100m \   //配置每个executor的内存
--executor-cores 3 \   // 配置每个executor的cpu core
--jars xxxx.jar,xxx.jar \
/usr/local/xxxx.jar

增加executor的数量可以增加执行性能(能够并行执行的能力就更强)
增加executor的内存量, 可以将中间的rdd进行cache, 如果内存较小可能会到值频繁GC
```

#### 2.增加程序的并行度

**并行度**:  spark作业中, 各个stage的task的数量, 也就是spark作业在各个stage的并行度

​	1. task 的数量, 至少设置成与spark作业的总的cpu core 的数量相同(理想情况)	

​	2. 官方推荐, task 的数量设置成 spark 作业的总的 cpu core 的 2-3 倍.

**设置spark application的并行度:**

```
//spark.default.parallelism
SparkConf conf = new SparkConf().set("spark.default.parallelism", "500")
```

#### 3.RDD持久化

​	默认情况下, 对此对一个RDD 执行算子获取不同的RDD, 都会对这个RDD以及之前的父RDD, 全部重新计算一次, 重读取HDFS/hive数据开始. 导致性能急剧降低

```
1. RDD架构重构与优化: 尽量的复用RDD, 相近的RDD可以抽取为一个公共的RDD, 供后面使用.
2. 公共RDD 持久化到内存(无序列化)
3. 持久化时可以序列化的, 如果持久化到内存的话, 可能会导致OOM. 当内存无法完全存放时, 可以优先考虑使用序列化的方式, 存储到内存中,将RDD的每个partition数据, 序列化成一个大的字节数组, 就一个对象, 大大减少内存的使用.(序列化后寸内存中)序列化的缺点时, 读取数据的时候需要反序列化.
4. 如果序列化的方式还是会OOM, 可以考虑内存 + 磁盘存储(无序列化).
5. 为了数据的高可靠, 如果内存充足, 可以使用双副本机制, 进行持久化
```

持久化方式:

```
双副本内存: RDD.persist(StorageLevel.MEMORY_ONLY_2);
默认: RDD.persist(StorageLevel.MEMORY_ONLY); 仅存内存
RDD.persist(StorageLevel.MEMORY_ONLY_SER); 序列化后存内存
RDD.persist(StorageLevel.MEMORY_AND_DISK); 内存+磁盘
RDD.persist(StorageLevel.MEMORY_AND_DISK_SER); 内存+磁盘+序列化
RDD.persist(StorageLevel.DISK_ONLY); 内存+磁盘+序列化
```

#### 4.广播大变量

​	当执行算子的时候, 用到了外部的变量, 默认执行时的每个task都会获取一份变量的副本, 如果task数量多, 外部变量又比较大的时候, 就会严重的消耗集群的资源.

​	**如果task使用大变量(1m -100m), 可能会导致额外的内存的开销, 就可以使用广播的方式: 将这个大变量广播出去, 而不是直接使用.**

​	首先广播变量在 driver上会有一份初始的副本, task首先会尝试在本地的BlockManager上找这个变量, 如果没有, 就会通过BlockManager到driver上, 将变量的数据拉取过来, 存放到自己的本地, 其他的task如果在本地找到了就可以直接使用.
	BlockManager(负责管理某个executor对应的内存,磁盘的数据) 可能会从远程的driver上获取, 也可能从离自己较近的BlockManager上去获取.

一般情况下, 一个节点一个executor

**广播变量的好处:**

​	不是每个task一份副本, 而是每个节点的executor一份副本, 可以上变量的副本量大大减少. 

设置方式:

```
Broadcast<?..> variableBroadcast = sc.broadcast(variable);  variable: 要广播的变量
使用时:
variable = variableBroadcast.getValue() 直接获取
```

#### 5.Kryo序列化

​	默认情况下, spark 使用Java 的序列化机制, ObjectOutStream/ObjectInputStream对象输入输出流.
这种默认的序列化机制, 处理起来比较方便, 只需要spark算子中使用的变量实现序列化接口即可.

**默认序列化的缺点:** 

​	默认的方式效率不高, 序列化速度较慢, 序列化后的数据占内存相对较大, 可以手动进行序列化的优化

​	spark 支持使用 Kryo序列化机制, Kryo序列化机制比Java的序列化机制相比, 速度要快, 序列化后的数据更小, 大概为Java的1/10.可以减少内存资源的开销.

**Kyro序列化机制: 启用后会生效的地方**
```
1. 算子函数中使用到的外部变量
2. 持久化RDD时进行序列化, 占内存更小
3. shuffle时也会生效
```

**Kryo的使用:**

​	Kryo没有被作为默认的序列化类库:  主要因为 Kryo 要求, 如果要达到它的最佳性能, 就一定要注册自定义的类(比如, 在算子中使用外部自定义的对象变量, 就必须去注册这个类, 否则达不到最佳性能)

**首先, 设置Kryo:**    			 

```
 sparkConf().set("spark.serializer","org.apache.spark.serializer.KryoSerializer")  
```

**然后, 注册使用到的自定义的类**

```
  sparkConf().registerKryoClasses(new Class[]{...}) 
```

#### 6.使用高性能的集合类库 fastutil

​	类似于 Guava, 扩展了Java的标准的集合框架, 提供了一些特殊类型的集合(Map, List, HashMap, ArrayList, HashSet等)
**特点:** 

```
1占用内存更小, 遍历索引更快
2每一种集合类型都实现了Java的标准接口
3提供额外的功能, 双向迭代器..

<!-- https://mvnrepository.com/artifact/fastutil/fastutil -->
<dependency>
    <groupId>fastutil</groupId>
    <artifactId>fastutil</artifactId>
    <version>5.0.9</version>
</dependency>
```

#### 7.调节数据本地化等待时长

**数据本地化:**
	首先, spark作业在分配分配任务的时候, 会优先将 task 分配到它的计算资源所在的节点上,这样可以减少网络的传入, 实现计算向数据牢笼.
	但是, 通常情况下, 并不能完全这样, 比如task要分配的节点没有多余的计算资源, 这个时候就只能重新分配到其他的节点上.
	对于task和资源不再同一个节点上的情况, task首先会通过节点的BloackManager获取计算资源, 如果没有, 就通过一个getRemote()方法,从数据所在的BlockManager上获取数据.
**数据本地化的级别:**

```
	PROCESS_LOCAL: 进程本地化, task和资源在通一个进程中, 即同一个executor中
	NODE_LOCAL: 节点本地化, 在同一个节点上,但是不再一个executor上
	NO_PREF: 对于task来说没有区别, 从哪里获取数据都一样
	RACK_LOCAL: 在同一个机架上的不同节点
	ANY: 不再同一个节机架上, 最差的情况
```

**什么时候需要调剂数据本地化等待时长?**
	1. 观察日志(使用client本地模式), 如果日志显示 starting task 的本地化级别大多是 PROCESS_LOCAL级别, 就不需要调节了
	2. 如果大多是 NODE_LOCAL 级别的化, 最好调节一下本地化等待时间, 然后反复观察, 看看是否有效
**调节方式:**

```
	spark.locality.wait 通用的设置, 默认3s
	spark.locality.wait.process 更精细的调节
	spark.locality.wait.node
	spark.locality.wait.rack
	
	new SparkConf().set("spark.locality.wait", "4")
```

#### 8.JVM调优及cache操作的内存占比

堆内存区域划分:

```
	-年轻代(old generation):
		--Eden区(占比较大):
		--survival区
		--survival区
	-老年代(young generation):
```

每次存放对象的时候, 都是放入eden区, 和其中一个surviour区, 另外一个surviour时空闲的,

​	当eden区和一个survivor放满了以后(spark作业运行中产生了大量的对象), 就会触发 minor gc, 小型垃圾回收. 把不再使用的对象, 从内存中清空.

​	清理掉了不再使用的对象之后, 那么也会将存活下来的对象,放入另一个空闲的survivor中.这里可能会出现问题, 默认**eden, survivor1, survivor2的内存占比8:1:1.** 
		如果存活下来的对象 占1.5, 也就是 一个survivor区域放不下, 此时就可能通过JVM的担保机制(不同JVM版本对应的行为), 将多余的对象, 直接放入老年代中.

​	如果JVM内存不够大, 可能频繁的导致年轻代满溢, 频繁的minor gc, 有些对象, 对此回收都没有回收掉.回导致短生命周期的对象年龄过大, 跑到老年代中.

​	老年代中可能内存不足, 存放了很多短生命周期, 导致老年代满溢, 导致频繁 full gc, 由于full gc的算法的设计针对于老年代中对象的数量很少, 满溢不频繁的情况, 因此full gc算法采用了不太复杂, 但是耗费性能的回收算法, full gc 很慢.

​	**minor gc / full gc 都会导致JVM线程停止工作, 等待垃圾回收结束.**

内存不充足的问题: 
```\
1. 频繁 minor gc, 也会导致spark频繁停止工作.
2. 老年代囤积了大量的短生命周期的兑现那个, 导致频繁的 full gc.
3. 严重影响spark的性能和运行的数度.
```


**JVM调优的第一点:** 

​	1.降低cache操作的内存占比: 让task执行算子时, 具有更多的内存, spark 中, 堆内存又被划分成两块, 一块专门用来给RDD的cache, persist 操作进行RDD缓存使用的, 另外一块, 就是给spark算子函数运行时使用的, 存放函数中自己创建的对象.

​	默认情况下,给RDD cache操作的内存占比时 0.6, 也就是60%的内存都了 cache操作. 但是通常情况下, cache操作不那么紧张, 而task算子函数中创建的对象过多, 就会导致频繁的 gc, 影响性能

​	针对这种情况, 可以通过spark ui. 如果在yarn上运行的话, 即使yarn 的界面, 去查看spark作业的运行统计, 很简单, 一层一层的点进去查看, 观察每个stage的运行情况,包括每个task的运行时间, gc时间, 如果发现gc太频繁, 时间太长, 既可以适当的调节该比例.

​	降低cache操作的内存占比, 算子函数的内存占比就提升了, 可以减少gc的频次, 提升性能.

**设置方式:**

```
spark.storage.memoryFraction 0.6->0.5->0.4->0.2
new SparkConf().set("spark.storage.memoryFraction", "0.4")
```

#### 9.JVM调优:调节executor堆外内存与连接等待时长, 需要在spark-submit 中设置

```
/usr/local/spark/bin/spark-submit\
--class cn.spark.sparktest.core.wordcount \
--num-executors 80 \
--driver-memory 6g \
--executor-memory 6g \
--executor-cores 3 \
--master yarn-cluster \
--queue roor.defalut \
--conf spark.yarn.executor.memoryOverhead=2048 \  // 设置executor的堆外内存(yarn模式)
--conf spark.core.connection.ack.wait.timeout=300 \ // 设置连接等待时长 300s
--jars xxxx.jar,xxx.jar \
/usr/local/xxxx.jar \
${1}
```

​	默认executor堆外内存 大概300M, 通常项目中, 真正处理大数据时, 这里都会出现问题, 导致spark作业崩溃, 此时就可以调节该参数, 到至少1G-2G

**1.executor 堆外内存调优:** 

​	有时spark处理的数据量非常大, 然后spark作业运行时, 经常报一些 shuffle file cannot find, executor, task host, out of memory, 等. 可能时executor的堆外内存不够用, 导致executor在运行时, 内存溢出, 然后导致后续的task运行时, 可能要从一些而executor中, 拉去 shuffle map output文件,但是executor可能已经挂掉了, 关联的 Blockmanager 不存在, 可能回到值 shuffle file not find, resubmitting task; executor lost, 最终导致spark作业彻底崩溃;

​	以上的情况, 可以考虑调节一下 executor 堆外内存. 也许可以避免, 此外堆外内存较大时,对性能来说也会有一些提升.


​	通常, 调节executor堆外内存, 可以避免掉某些JVM OOM的问题, 同时提升作业的性能.

**2.executor 连接等待时长:** 

​	executor 优先从自己本地关联的 blockManager中获取数据, 如果本地没有就会去远程的executor的Block Manager上获取数据, 通过网络访问, 如果远程的executor正好在进行垃圾回收, 就会没有响应, 就会卡住, spark默认的网络连接的超时时长是 60s, 如果还是无法建立连接, 就连接失败.

​	碰到一种情况, 偶尔情况下, 报 file id值 uuid(xxx-xxxx-...) not found, file lost等.这种情况可能是因为远程的executor正在gc,导致访问时, 建立不了连接, 无法获取数据, 最终导致spark作业崩溃, 也可能导致反复的导致DAGScheduler, 提交stage,影响spark作业性能.

​	将**--conf spark.core.connection.ack.wait.timeout=300** 设置较大, 通常可以避免部分的偶尔出现的文件拉去失败的问题.

#### 10.shufflue调优

**shuffle原理:**

​	发生的情形通常发生在一下几个算子中, groupbykey, reducebykey, countbykey, join等.

​	例如, groupbykey, 要把分布在集群中各个节点上的数据中的相同key对应的value, 都集中到集群中的通过一个节点上, 更准确地说, 就是集中到一个节点的一个executor的一个task上, 然后, 将集中起来的key对应的values进行相应的处理.

​	**shuffle一定会分为两个stage来完成**, 因为这是一个逆向工程, 不是stage决定shuffle, 而是shuffle决定stage.在某个action操作触发时, DAGscheduler 会负责将job划分为多个stage, 划分的依据是, 如果发现有会触发shuffle的算子, 就将这个操作的前半部分, 以及之前所有的RDD和transforma操作, 划分为一个stage, shuffle操作的后半部分, 以及后面的stransformation操作, 直到下一个action操作, 划分为下一个stage.

**1.合并map端输出文件**

```
new SparkConf().set("spark.shuffle.consolidateFiles","true")
如果不合并map端的输出文件, 如果task数量较多的化, 就会发生大量的mao端输出文件的操作, 严重影响性能.
```

**2.调节map端缓冲区与reduce内存占比**

```
spark.shuffle.file.buffer 默认32k
spark.shuffle.memoryFraction 0.2
new SparkConf().set("spark.shuffle.file.buffer","32")
new SparkConf().set("spark.shuffle.memoryFraction","0.2")
```

​	**map端缓冲区**: 默认情况下, shuffle的map端task输出到磁盘的时候, 会统一先写入每个task自己关联关联的一个内存缓冲区中. 默认是32kb, 每一次, 当内存缓冲区满溢的之后, 才会进行spill操作, 将缓冲区中的文件溢写到磁盘.

​	**reduce内存占比**: reducer端task在拉取到数据后, 会使用 hashmap的数据格式, 来对key对应的values进行汇聚, 针对对应的values, 执行自定义的聚合函数操作, 比如 \_+\_,  reduce task 在进行汇聚, 聚合等操作是, 实际上就是在自己对应的executor的内存, executor(JVM进程, 堆), 默认executor内存中划分给reduce task进行聚合的内存占比 0.2.  那么, 如果reduce端task拉取过来的数据过多, 导致内存中存放不下, 这个时候默认就是将存储不下的数据都溢写到磁盘文件中.

**什么时候需要调节?**
	如果spark作业在yarn模式下运行, 可以通过yarn的界面产看对应的application, 如果发现磁盘的 write和read 很大, 这个时候, 就可以考虑调价这两个参数.
	调节的原则,  spark.shuffle.file.buffer, 每次扩大一倍, 然后查看效果 ,spark.shuffle.memoryFraction每次增加 0.1 查看效果.

**3.HashShuffleManager与SortShuffleManager**

```
spark.shuffle.manager : hash, sort, tungsten-sort(自己实现内存管理)
spark.shuffle.sort.bypassMergeThreshold : 200
new SparkConf().set("spark.shuffle.manager","hash")
//spark 1.2.x 以后, 默认的shufflemanager 就改为 SortShuffleManager了
```

**SortShuffleManager 与 HashShuffleManager两点不同:**

```
1. SortShuffleManager 会默认对每个reduce task要处理的数据进行排序
2. SortShuffleManager 会避免向 HashShuffleManager 那样默认去创建多分磁盘文件. 一个task, 只会写入一个磁盘文件, 不太能够reduce task的数据, 用offset来划分界定.
```

​	可以自己设定个阈值, 默认是200, 当reduce task 数量少于等200的时候(就不会排序了), 也就是map端创建的输出文件小于等于200, 最后会将所有的输出文件合并为一个文件. 这样做的好处是, 可以避免不必要的sort排序, 节省性能的开销, 而且还能将多个reduce task的文件合并成一份文件, 节省了reduce task拉取数据的磁盘io开销.

​	在spark 1.5.x以后, 对shuffleManager有出来了一种新的manager, tungsten-sort(钨丝), 即 钨丝sortShuffleManager.钨丝sortShuffleManager效果个sortShufflemanager 差不多, 不同在于, 钨丝manager 使用了自己实现的一套内存管理机制, 性能上具有很大的提升,而且可以避免shuffle过程中给大量的OOM, GC等内存相关的异常.

```
1.如果不需要排序的化,建议使用最基本的HashShuffleManager, 因为排序是需要额外的开销的
2.如果需要排序的化, 可以使用sortshufflemanager, 但是注意reduce task的数量应该超过两百, 这样sort, merge(多文件合并)的机制才能生效.
3.如果希望每个task输出的文件最终是会合并成一份, 可以调节bypassMergeThreshold这个阈值.
```

#### 11.算子调优 mappartition

spark中最基本的原则是,一个task处理一个RDD 的 partition

**MapPartition操作的优点:** 

```
	1.普通的Map, 一个partition中有多少条数据, 那么function就是执行多少次.	
	2.但是, 使用 MapPartition操作, 一个task仅仅会执行一次function, function一次接收所有的partition数据, 只需要执行一次, 性能比较高.
```

**MapPartition操作的缺点:**

```
	普通的map操作通常不会导致OOM
	但是MapPartition操作, 对于大量数据来说, 可能就会出现OOM
```

**什么时候适合使用 MapPartitin:** 数据量不是特别大, 使用或会有一些提升.

**使用实例:**
	普通情况: RDD.mapToPair(new PairFunction<Row, ...>()){...}, Row: 一次传入一条数据
	Map:      RDD.mapPartitionsToPair(new PairFlatMapFunction<Iterator<Row>, ...>){...}, Iterator<Row>: 迭代器中包含一个分区的数据

#### 12.算子调优 filter后使用coalesce减少分区数量

​	默认情况下, 经过了filter算子之后, RDD中每个分区的数量可能不太一样了(初始情况下可能差不多)
出现的问题:

```
1. 每个partition的数据量会减少, 但是在后续的处理中, 还是要跟partition数量一样的task, 来进行数据, 有些资源浪费.
2. 每个partition的数据不一样, 会导致, 后面的每个task处理每个partition的时候,每个task要处理的数据量就不同, 这个时候容易发生 数据倾斜.
```

​	针对第一个问题:希望可以将partition进行压缩, 因为数据量小了, 那么partition的数量可以对应的减少, 不必对只有一点数据partition启动一个task来计算.
	针对第二个问题: 解决方式和第一的问题一样, 也是压缩partition, 尽量让每个partition中的数据量差不多, 就可以避免这个问题.

具体的实现:
	coalesce算子: 主要是在filter操作后, 针对每个partition的数据量各不相同的情况, 来压缩partition的数量, 减少partition的数量, 让每个partition的数据尽量均匀,紧凑.
	RDD.filter(...).coalesce(100); 100:过滤后的partition数量压缩到100

#### 13.使用foreachPartition优化写数据性能

默认的foreach的性能缺陷:
	首先, 对于每一条数据, 都要单独的调用一次function, task为每个数据都会区执行一次function.如果一个partition有100W条数据, 就会调用100w次. 
	数据库连接的创建非常消耗性能. 虽然可以创建固定大小的数据库连接池, 但是,如果要往数据库中写入数据, 有100w条数据, 就要发送100w次sql.

**foreachPartition 优点: 在生产环境中使用.**

		1. 对于写的function函数, 之调用一次, 一次传入partition的所有的数据.
		2. 只要创建或者获取一个数据库连接就可以
		3. 只要向数据库发送一次sql 和多组参数即可

**缺点**: 一下传入一个partition的数据, 如果数据量大, 容易导致OOM

#### 14.使用repartitio解决sparkSQL低并行度的问题

**并行度**: 自己可以调节和设置, 在项目中, 最好设置一下常见的方式

```
1. spark.default.paralielism (sparkSQL时不会生效)
2. textFile(), 传入第二个参数
```

**设置的并行度, 在那些情况下会生效:**
	如果没有使用sparkSQL DataFrame, 那么整个spark作业默认的所有stage的并行度都是设置的参数. 除非使用了类似 colalesce, 所见partition数量.

​	如果使用了 sparkSQL, 那么使用了sparkSQL的stage的并行度, 没有办法指定, sparkSQL自己会默认根据hive表对应的hdfs文件的block, 自动设置sparkSQL的stage, 

​	**sparkSQL默认情况下, 它的并行度无法设置**, 可能会导致问题, 也可能没有问题, 有可能sparkSQL操作中所在的stage中, 那些transformation操作出现了复杂的业务逻辑, 如果sparkSQL默认把task的数据设置的很小, 导致这个stage就会很慢.

**解决SpakrSQL无法设置并行度和task数量的方法:**
	**使用repartition算子,** sparkSQL这一步的并行度和task的数据无法设置, 但是可以将sparkSQL查询出来的RDD, 使用repartition算子,重新进行分区, 后续的并行度, 就会根据设置的来了.

#### 15.reducebykey本地聚合

​	reducebykey相较于普通的shuffle操作, 比如groupbykey, 它的一个特点是, 会进行map端的本地聚合, 
对map端给下个stage每个task创建输出文件时, 在写数据前, 就会进行本地的combiner操作.

**reducebykey的性能提升**
```
1. 本地聚合后, 在map端的数据量就减少了, 减少了磁盘io.
2. 下一个stage拉取数据量也就小了, 减少了网络传输.
```

