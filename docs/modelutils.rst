modelutils：Django 模型工具
========================================

``xyz_util.modelutils`` 提供模型序列化、统计、关系检查、自定义字段和跨库复制。
在完成 Django 初始化后导入；项目需启用 ``django.contrib.contenttypes``。

序列化
------

.. code-block:: python

   import json
   from xyz_util.modelutils import model2dict, queryset2dictlist, JSONEncoder

   data = model2dict(product, fields=['id', 'name', 'price'])
   rows = queryset2dictlist(Product.objects.all(), exclude=['price'])
   content = json.dumps(data, cls=JSONEncoder, ensure_ascii=False)

* ``model2dict(obj, fields=None, exclude=None)``：普通字段转字典，不含多对多；
  外键输出关联主键。fields 省略或为空表示全部字段，exclude 优先。
* ``queryset2dictlist(qset, ...)``：字典列表；``queryset2dictdict(qset, ...)``：以主键为键的字典。
* ``jsonSpecialFormat(value)``：Decimal 转 float，日期转字符串，模型转主键；
  不递归转换容器。datetime 格式为 YYYY-MM-DD HH:MM:SS。
* ``JSONEncoder``：支持模型、QuerySet 和文件字段，其余沿用 DjangoJSONEncoder。
  模型 QuerySet 输出主键列表，values() QuerySet 输出字典列表。

统计
----

.. code-block:: python

   from xyz_util.modelutils import count_by, multi_group_by, stat_by, distinct

   counts = count_by(Product.objects.all(), 'status', sort='-')
   # [('published', 12), ...]
   groups = multi_group_by(Product.objects.all(), ['status', 'category_id'])
   # [{'status': 'published', 'category_id': 1, 'C': 8}, ...]
   stats = stat_by(Product.objects.all(), {
       '全部': {}, '已发布': {'status': 'published'},
   }, 'category_id')
   # {1: {'全部': 10, '已发布': 8}, ...}
   statuses = list(distinct(Product.objects.all(), 'status'))

* ``count_by(qset, group, new_group=None, count_field='id', distinct=False, sort=None)``：
  返回分组与数量的二元组列表。sort=None 按分组字段排序，空字符串按数量升序，
  '-' 按数量降序；非 id 主键模型可传 count_field='pk'。
* ``multi_group_by(qset, group)``：多字段分组，计数键为 C；group 支持列表或逗号分隔字符串。
* ``stat_by(qset, fields, group)``：按多组过滤条件统计，缺失组合不补零。
* ``group_by(qset, group)``：只返回分组值列表；需要数量时使用 count_by。
* ``distinct(qset, field_name)``：返回排序、去重后的单列 QuerySet。

字段与展示
----------

.. code-block:: python

   from xyz_util.modelutils import get_related_field, object2dict4display, QuerysetDict

   field = get_related_field(Product, 'category.name')
   display = object2dict4display(product, ['name', 'category.name'])
   # 每项包含 name、verbose_name、value；choices 字段显示对应标签
   names = QuerysetDict(Product.objects.all(), 'pk', 'name')
   name = names.get(1, '未找到')

* ``find_field(model_or_meta, predicate)``：查找首个满足条件的字段。
  ``get_datetime_field`` 查找日期字段，``get_generic_foreign_key`` 查找泛型外键；未找到均返回 None。
* ``get_related_fields(obj, path)`` / ``get_related_field(obj, path)``：取得路径字段列表或末项，
  支持模型、实例和 QuerySet，路径可用点号或双下划线。
* ``get_related_field_verbose_name(obj, path, start_position=0)``：拼接路径字段的展示名。
* ``get_relations(m1, m2)`` / ``get_model_related_field(m1, m2)``：取得对应关系列表或首项；
  前者也接受 'app.Model' 字符串。
* ``get_field_verbose_name(field)``、``get_model_field_verbose_name_map(model)``、
  ``get_model_verbose_name_map()``：读取展示名、展示名到字段的映射、展示名到模型列表的映射。
* ``get_object_accessor_value(record, accessor)``：通过 datautils.A 读取展示值；
  ``object2dict4display`` 批量生成展示字典，关系路径建议统一用点号。
* ``get_objects_accessor_data(accessors, content_type_id, object_ids)``：生成器，逐对象输出值列表。
* ``QuerysetDict(qset, keyFieldName, valueFieldName)``：每次读取执行查询，未命中返回默认值；
  下标读取未命中返回 None。

``translate_model_values(model, values, fields=None)`` 将展示名和 choices 标签转换成字段值，
需显式列出 fields。外键、多对多会按关联对象的 name 执行 get_or_create，
因此可能写数据库；返回的多对多列表需调用方自行 set。

自定义字段
----------

.. code-block:: python

   from django.db import models
   from xyz_util.modelutils import TimeFieldMixin, JSONField, WordSetField

   class Article(TimeFieldMixin):
       name = models.CharField(max_length=100)
       metadata = JSONField(default=dict)
       keywords = WordSetField(default=list)

* ``TimeFieldMixin``：抽象模型，提供自动填写的 create_time、modify_time。
* ``CodeMixin``：code 为空时根据 name 自动生成编码；需定义这两个字段，放在 Model 之前继承。
* ``JSONField``：文本存储 JSON；``SmallJSONField``：字符列存储，需设置 max_length；
  ``KeyValueJsonField``：使用键值编辑表单。
* ``AutoJSONField(default=dict)``：Django 3.1 起按当前连接的
  ``supports_json_field`` 选择存储方式。支持时使用 Django 的 JSONField，
  可用 ``filter(metadata__status="active")`` 查询键值。SQLite 仍使用文本列，
  并添加 JSON 有效性约束。不支持时或 Django 版本更早时使用文本存储，
  仅依赖整列读写。使用 Django 内置 JSONField 时，保存 Python 的 None
  会写入 SQL NULL，允许空值需设置 ``null=True``。
* ``WordSetField``：以换行分隔存储字符串列表，不自动去重。
* ``CompositeChoicesField(choice_set=..., format_str=..., max_length=...)``：复合选项字典存储为 JSON。
* ``CommaSeparatedIntegerField(max_length=..., choices=...)``：逗号分隔整数，表单使用复选框。
* ``MutipleGetFieldDisplayModelMixin``：将逗号分隔的选项值转换成标签；保留原有类名拼写。

已有 ``JSONField`` 继续使用文本列。改用 ``AutoJSONField`` 前请检查存量数据能否
转换为目标数据库的 JSON 类型，生成并检查迁移后再执行。数据库升级后若 JSON
支持发生变化，也需核对实际列类型和约束，Django 不会仅因能力变化自动生成迁移。

``CharCorrelation([F('name'), text])`` 可用于 annotate，计算字段包含 text 中多少个
不同字符；支持关联字段路径，匹配值使用参数绑定，空文本结果为 0。

关系与复制
----------

* ``move_relation(src, dest)``：将反向一对多、一对一关系改指向目标，不删除源对象；
  不包含多对多。多步操作需要原子性时，由调用方使用 transaction.atomic。
* ``get_generic_related_objects(src, target_model)``：查询目标模型中泛型外键指向源对象的记录。
* ``get_model_dependants(model)``：返回当前模型引用的外键模型标签集合。
* ``get_all_model_dependants()`` / ``build_dependency_graph()``：返回“被引用模型 → 引用者”的映射，
  值分别为列表或集合；不含多对多中间表。
* ``topological_sort(graph)``：按该方向排序，被引用模型优先，有环则抛出异常。

.. code-block:: python

   from xyz_util.modelutils import TransferOneByOne

   transfer = TransferOneByOne('source', conn_config={'NAME': '/path/to/source.sqlite3'})
   count = transfer.trans('shop.Product', real=False)  # 只统计源记录
   # 核对源和目标配置后执行：
   # transfer.trans('shop.Product')

``BaseTransfer`` 从 default 复制连接配置，再覆盖 conn_config，目标固定为 default。
源库和目标库需已有表结构。``TransferOneByOne`` 按唯一键匹配，缺失时创建并递归映射外键，
已有记录不更新。not_create_models 可指定禁止创建的模型标签列表。

常用方法：``get_unique_keys(model)`` 推断查找键，``get_twin_id(obj, uks=None)`` 取得目标主键，
``trans(model, cond=None, exclude=None, real=True)`` 批量复制，
``trans_relations(model, relations=None)`` 复制显式指定的关系模型。
主键映射保存在 model_pk_map。真实复制默认开启，逐条失败会打印并继续；
不会自动复制全部多对多关系，也不处理循环外键。先在数据库副本验证复制结果。

兼容性
------

本次以 Python 3.13、Django 5.2 和 SQLite 验证。保留原有公开名称和文本存储格式。
TimeFieldMixin 现在会注册两个时间字段，已有模型需运行 makemigrations 并检查新增列；
迁移已有数据时按 Django 提示提供时间默认值。distinct() 现在会实际去重。
