sqlalchemyutils：数据库连接、查询与写入
=======================================

模块路径：``xyz_util.sqlalchemyutils``，源码：``xyz_util/sqlalchemyutils.py``。
本模块提供原生 SQL 执行、多数据库连接、表反射、Django 风格查询和 Flask 集成。
查询结果通常为字典，批量结果为字典列表；日期、Decimal 等字段保留 Python 原始类型，
不会自动转换为 JSON。

安装依赖
--------

.. code-block:: sh

   pip install 'SQLAlchemy>=2,<3'
   # 使用 MySQL 时额外安装
   pip install pymysql
   # 使用 FlaskDB 时额外安装
   pip install Flask Flask-SQLAlchemy

以下示例使用 SQLAlchemy 2.x API 和 Python 自带的 SQLite 驱动。

快速开始
--------

这段示例可以独立运行，不需要外部数据库：

.. code-block:: python

   from xyz_util.sqlalchemyutils import DatabaseManager, Count, Avg

   db = DatabaseManager('sqlite:///:memory:')
   try:
       db.execute('''
           CREATE TABLE users (
               id INTEGER PRIMARY KEY,
               name TEXT NOT NULL UNIQUE,
               age INTEGER,
               department TEXT
           )
       ''')
       users = db.reflect_table('users')
       users.objects.bulk_create([
           {'name': 'Alice', 'age': 30, 'department': '研发'},
           {'name': 'Bob', 'age': 17, 'department': '研发'},
       ])

       print(users.objects.filter(age__gte=18).values('name', 'age'))
       # [{'name': 'Alice', 'age': 30}]

       print(users.objects.aggregate(total=Count(), average_age=Avg('age')))
       # {'total': 2, 'average_age': 23.5}
   finally:
       db.close()

后续 ``users`` 示例均假设已按上例建表、插入数据并反射，且数据库尚未关闭。

连接与事务
----------

``DatabaseManager(database_uri=None, binds=None, echo=False, pool_size=5, max_overflow=10)``
创建主引擎及命名绑定引擎。``echo=True`` 输出 SQL；连接启用 ``pool_pre_ping``。
SQLite 不传入 ``pool_size`` 和 ``max_overflow``。

显式传入 ``binds`` 时也需要提供主库 ``database_uri``，不能只配置绑定库。
两者均未提供时，读取环境变量：

* ``SQLALCHEMY_URI``：主库 URI，默认 ``mysql+pymysql://localhost``。
* ``SQLALCHEMY_BINDS``：每行 ``绑定名:URI``，在第一个冒号处分隔；
  例如 ``archive:sqlite:///archive.db``，由 ``datautils.str2dict`` 解析。

.. code-block:: python

   db = DatabaseManager(
       'sqlite:///main.db',
       binds={'archive': 'sqlite:///archive.db'},
   )
   db.execute('CREATE TABLE IF NOT EXISTS logs (message TEXT)', bind_key='archive')
   db.execute('INSERT INTO logs VALUES (:message)',
              {'message': 'started'}, bind_key='archive')
   rows = db.query('SELECT * FROM logs', bind_key='archive')
   engine = db.get_engine('archive')
   db.close()

``query(sql, params=None, bind_key=None)`` 返回字典列表；
``execute(sql, params=None, bind_key=None)`` 返回 ``None``。
用 ``:name`` 占位符绑定数据值，不要通过字符串拼接插入用户输入。
``bind_key=None`` 使用主库，其他键应为已配置的绑定名。

每次 query、execute 或管理器终结操作都会新建独立会话，正常退出时提交，
异常时回滚并继续抛出，最后关闭会话。需要多个 SQL 在同一事务中执行时使用：

.. code-block:: python

   from sqlalchemy import text

   with db.get_session() as session:
       session.execute(text('UPDATE users SET age = :age WHERE name = :name'),
                       {'age': 31, 'name': 'Alice'})
       session.execute(text('DELETE FROM users WHERE name = :name'),
                       {'name': 'Bob'})

``get_session(bind_key=None)`` 也可选择绑定库。不要假设多次管理器调用共享该事务。
使用完毕后调用 ``close()`` 释放所有引擎的连接池。

表反射与 ORM 模型
-----------------

``reflect_table(table_name, bind_key=None, schema=None)`` 返回 SQLAlchemy ``Table``，
并附加 ``objects`` 管理器。表须事先存在；反射不会建表。
``schema`` 传给 SQLAlchemy，不会从 ``table_name`` 自动拆分。

.. code-block:: python

   users = db.reflect_table('users')
   record = users.objects.get(name='Alice')

ORM 模型需要手动创建管理器，也可以直接使用 ``ModelOperations.query``：

.. code-block:: python

   from sqlalchemy import Column, Integer, String
   from sqlalchemy.orm import declarative_base
   from xyz_util.sqlalchemyutils import ModelManager, ModelOperations

   Base = declarative_base()

   class User(Base):
       __tablename__ = 'users'
       id = Column(Integer, primary_key=True)
       name = Column(String, unique=True, nullable=False)
       age = Column(Integer)
       department = Column(String)

   operations = ModelOperations(db)
   User.objects = ModelManager(operations, User)
   rows = User.objects.filter(age__gte=18).all()
   same_rows = operations.query(User).filter(age__gte=18).all()

``ModelManager(operations, model, bind_key=None)`` 支持 ORM 模型和反射 Table。
``manager.using('archive')`` 返回选择另一数据库的新管理器；目标库需有兼容表结构。
它不会重新反射表结构或移除 Table 自带的 schema。

链式查询
--------

``filter``、``exclude``、``order_by``、``limit``、``offset`` 返回新的 ``QuerySet``，
保留原查询。每次求值重新执行 SQL，不缓存结果。

.. code-block:: python

   adults = users.objects.filter(age__gte=18)
   rows = adults.exclude(name='Bob').order_by('-age', 'id').all()
   page = adults.order_by('id')[0:20].all()
   names = adults.values_list('name', flat=True)

过滤条件使用 ``字段__操作符=值``，省略操作符表示相等。
同一次 filter 的多个条件及多次 filter 之间均为 AND。
``exclude(a=1, b=2)`` 表示 ``NOT (a = 1 AND b = 2)``。

.. list-table::
   :header-rows: 1

   * - 操作符
     - 含义
   * - exact、ne
     - 等于、不等于
   * - gt、gte、lt、lte
     - 大于、大于等于、小于、小于等于
   * - in
     - 属于可迭代集合，不能传字符串或 bytes
   * - like、ilike
     - LIKE 匹配；后者请求忽略大小写
   * - contains、icontains
     - 包含文本
   * - startswith、istartswith
     - 以文本开头
   * - endswith、iendswith
     - 以文本结尾
   * - isnull
     - 是否为 NULL，值必须为 bool

LIKE 的 ``%`` 和 ``_`` 是通配符，文本匹配不自动转义这些字符，
大小写行为也受数据库及排序规则影响。不支持跨关系字段（如 ``team__name__exact``）、
OR 条件接口或任意 Django 查询语法。非法字段、操作符等会抛出 ``ValueError``。

``order_by('-age', 'id')`` 使用前缀 ``-`` 降序，也接受 SQLAlchemy 排序表达式。
再次调用 order_by 会替换之前的排序，``order_by()`` 清空排序。
``limit(n)``、``offset(n)`` 接受非负整数或 None，None 清除相应限制。

终结操作和结果：

.. list-table::
   :header-rows: 1

   * - 方法
     - 结果
   * - ``all()``
     - 字典列表，无结果为 []
   * - ``first()``
     - 第一条字典，无结果为 None
   * - ``one()、get(条件)``
     - 唯一一条字典；get 会追加过滤条件
   * - ``count()``
     - 匹配记录总数，忽略排序、limit、offset
   * - ``exists()``
     - 是否匹配记录，忽略排序、limit、offset
   * - ``values(*fields)``
     - 所选字段的字典列表；不传字段则选择全部列
   * - ``values_list(*fields)``
     - 元组列表；不传字段则选择全部列
   * - ``values_list('name', flat=True)``
     - 单字段值列表；flat=True 必须指定且仅指定一列

``one`` / ``get`` 没有结果时抛出 ``sqlalchemy.exc.NoResultFound``，
多条结果时抛出 ``sqlalchemy.exc.MultipleResultsFound``。
普通查询的 limit / offset 也作用于 one / get。

迭代 QuerySet 相当于执行 all()，会先载入所有结果。
``qs[0]`` 立即查询并返回字典，越界抛出 IndexError；``qs[0:10]`` 返回查询集。
负索引和负边界切片不受支持。带非 1 步长的切片立即加载当前查询结果并返回列表。
分页应指定稳定排序，如 ``order_by('id')``。

创建与更新
----------

写入方法属于 ``ModelManager``，不属于 ``QuerySet``；
不能调用 ``filter(...).create(...)``，也没有 QuerySet.update / delete 方法。
需要这些操作时使用原生 SQL 或 ``get_session``。

.. code-block:: python

   record = users.objects.create(name='Carol', age=28, department='运营')
   records = users.objects.bulk_create([
       {'name': 'David', 'age': 22, 'department': '运营'},
   ])
   record, created = users.objects.get_or_create(
       name='Eve', defaults={'age': 25, 'department': '研发'},
   )
   record, created = users.objects.update_or_insert(
       lookup={'name': 'Eve'}, defaults={'age': lambda: 26},
   )

* ``create(**data)``：返回记录字典。Table 有可取回的主键时重新查询，包含数据库默认值；
  无可用主键时仅返回提交的数据。ORM 路径在 flush 后序列化。
* ``bulk_create(data_list)``：同一事务内逐条创建，按输入顺序返回字典列表；空输入返回 []。
* ``get_or_create(defaults=None, **lookup)``：找到则直接返回，否则创建。
* ``update_or_insert(lookup, defaults=None)``：找到则用 defaults 更新，否则创建。

后两者返回 ``(记录字典, 是否新建)``，lookup 必须非空，且 lookup / defaults
只接受精确列名。匹配多行抛出 MultipleResultsFound。
创建时 defaults 中的同名字段覆盖 lookup；defaults 的 callable 仅在实际写入时调用。
这些方法通过先查询再写入实现，不是数据库原生的原子 UPSERT；并发调用应配合唯一约束，
唯一冲突等数据库异常会继续抛出，不自动重试。

聚合与分组
----------

.. code-block:: python

   from xyz_util.sqlalchemyutils import Count, Sum, Avg, Min, Max

   stats = users.objects.filter(age__gte=18).aggregate(
       total=Count(),
       departments=Count('department', distinct=True),
       total_age=Sum('age', default=0),
       average_age=Avg('age'),
       youngest=Min('age'),
       oldest=Max('age'),
   )
   groups = users.objects.group_by('department').aggregate(
       total=Count(), average_age=Avg('age'),
   )

``aggregate(**aliases)`` 返回单个字典；
``group_by(*fields).aggregate(**aliases)`` 返回包含分组字段及聚合别名的字典列表。
分组结果没有保证的排序，原 QuerySet 的 order_by 不用于分组统计。

聚合构造参数为 ``field=None, distinct=False, default=None``。
Count() / Count('*') 统计行数；Count('field') 不计 NULL。
Sum、Avg、Min、Max 需要指定字段。distinct=True 对指定字段去重；
统计去重值请明确指定字段。default 非 None 时通过 COALESCE 替代 NULL 结果。
空结果的 Count 为 0，其他聚合通常为 None，可使用 default 设置替代值。

至少需要一个聚合项；分组至少指定一个字段，聚合别名不能覆盖分组字段。
设置了 limit / offset（包括切片）的查询集不能聚合或分组，会抛出 ValueError。

ModelOperations 辅助接口
------------------------

以下接口适合已有 ORM 模型的调用代码：

* ``update_or_create(model, lookup, defaults=None, create_only=None, bind_key=None)``：
  按 lookup 精确查找第一条，存在则更新，不存在则创建；返回字典，不返回 created 标志。
  create_only 是仅创建时写入的字段名集合，其值仍从 defaults 提供。
* ``bulk_insert(model, data_list, bind_key=None, batch_size=1000)``：
  ORM 批量插入，返回数量；所有批次在同一事务，batch_size 应为正整数。
* ``to_dict(instance, follow=None, exclude=None)``：转换 ORM 实例为 OrderedDict；
  follow 指定需要递归序列化的关系名集合，exclude 指定排除字段集合；None 输入返回 None。
  应在有效会话内访问关系，并避免 follow 形成循环；没有循环检测。
* ``filter_fields(model, data)``：对有 __table__ 的模型按数据库列名筛选字典；
  对 Table 等没有 __table__ 的对象原样返回。它不会自动用于其他写入方法。
* ``normalize_filter(model, filters)``：将上述过滤字典转换成 SQLAlchemy 条件表达式。
* ``model_name``、``column_names``、``model_field``：读取模型名称、列属性名和字段对象；
  model_field 找不到字段时返回 None。

Flask 集成
----------

``FlaskDB`` 使用独立的配置规则，不读取 DatabaseManager 的 SQLALCHEMY_URI：

.. code-block:: python

   import os
   from flask import Flask
   from xyz_util.sqlalchemyutils import FlaskDB

   # 实际部署时由环境提供；CONN 不包含 mysql+pymysql:// 前缀。
   os.environ['CONN'] = 'user:password@127.0.0.1/app?charset=utf8mb4'
   app = Flask(__name__)
   database = FlaskDB(app)
   rows = database.query('SELECT 1 AS value')

``flask_db(app, env_name='CONN')`` 优先复用 app.extensions['sqlalchemy']，
否则从指定环境变量读取连接信息，加上 ``mysql+pymysql://`` 前缀，
设置 SQLALCHEMY_TRACK_MODIFICATIONS=False 并初始化 Flask-SQLAlchemy。
FlaskDB(app) 内部调用该函数；ensure_context() 在需要时进入 app context。

可用 ``DBS`` 环境变量按行声明额外绑定：

.. code-block:: text

   archive
   analytics -> user:password@127.0.0.1/analytics?charset=utf8mb4

裸库名通过替换主 URI 中的 ``/主库名?`` 生成新 URI，所以主 URI 需带查询参数；
完整连接行使用 ``绑定名 -> 连接信息``。主库名本身也会成为绑定名。
多个完整连接项与裸库名混用时，实现中的库名变量会变化；建议需要多个绑定时
都使用完整连接行，并检查最终 SQLALCHEMY_BINDS 配置。

FlaskDB 提供：

* ``query(sql)``：返回字典列表。
* ``execute(sql)``：执行并提交，返回 None。
* ``reflect_model('table')`` / ``reflect_model('bind.table')``：反射为 ORM 模型；
  点号前缀表示绑定名，表需要可映射的主键。
* ``update_or_create(model, defaults=None, create_only=None, **lookup)``：
  接受 ORM 模型或可反射的表名字符串，返回记录字典。

FlaskDB 的 query / execute 不提供 params 参数；需要参数绑定时使用
Flask-SQLAlchemy 的 session.execute(text(sql), params) 或 DatabaseManager。
FlaskDB.update_or_create 查找第一条记录，create_only 为仅创建字段集合；
更新路径会从传入的 defaults 字典移除这些字段，因此应传入字典副本，
且指定 create_only 时同时提供 defaults 字典。
它不提供 DatabaseManager.get_session 的自动异常回滚封装，
失败后应按 Flask-SQLAlchemy 的会话生命周期处理 rollback。

模块级辅助函数
--------------

* ``model_clean(model, rd)``：只保留 model.__table__ 中的数据库列名。
* ``as_dict(instance, follow=None)``：ORM 实例转 OrderedDict；支持递归关系，
  没有 exclude 参数或循环检测；None 输入返回 None。
* ``normalize_filter(model, filter)``：早期 ORM 过滤函数，仅支持
  gt、gte、lt、lte、ne、in；其他后缀也按相等处理。
  它与 ModelOperations.normalize_filter 的校验和操作符支持不同。
* ``load_config()``：返回环境配置的 ``(主库 URI, 绑定字典)``。
* ``ContextExists``：空上下文管理器，供 FlaskDB.ensure_context 复用已有应用上下文。
