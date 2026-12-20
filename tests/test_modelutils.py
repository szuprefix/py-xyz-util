"""Run with: python -m unittest discover -s tests -p test_modelutils.py."""
import json
import unittest
from unittest.mock import patch

import django
from django.conf import settings

if not settings.configured:
    settings.configure(
        INSTALLED_APPS=['django.contrib.contenttypes'],
        DATABASES={'default': {'ENGINE': 'django.db.backends.sqlite3', 'NAME': ':memory:'}},
        SECRET_KEY='modelutils-tests', USE_TZ=True,
    )
django.setup()

from django.core.exceptions import FieldDoesNotExist, ValidationError
from django.db import connection, models
from django.forms import modelform_factory
from xyz_util import modelutils as utils


class Category(models.Model):
    name = models.CharField(max_length=100, unique=True)
    status = models.CharField(max_length=20, choices=[('active', '启用')])

    class Meta:
        app_label = 'contenttypes'


class Item(utils.CodeMixin, utils.TimeFieldMixin):
    name = models.CharField(max_length=100)
    code = models.CharField(max_length=100, blank=True)
    category = models.ForeignKey(Category, on_delete=models.CASCADE)
    metadata = utils.JSONField(default=dict, blank=True)
    payload = utils.AutoJSONField(default=dict, null=True, blank=True)
    compact = utils.SmallJSONField(max_length=100, default=dict, blank=True)
    pairs = utils.KeyValueJsonField(default=dict, blank=True)
    words = utils.WordSetField(default=list, blank=True)
    composite = utils.CompositeChoicesField(
        max_length=100, choice_set={'size': [('s', '小')]},
        format_str='尺寸 %(size)s', default=dict, blank=True,
    )
    numbers = utils.CommaSeparatedIntegerField(
        max_length=100, choices=[('1', '一'), ('2', '二')], blank=True,
    )

    class Meta:
        app_label = 'contenttypes'
        constraints = [models.UniqueConstraint(fields=['name', 'category'], name='unique_item')]


class ModelUtilsTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        with connection.schema_editor() as editor:
            editor.create_model(Category)
            editor.create_model(Item)

    @classmethod
    def tearDownClass(cls):
        with connection.schema_editor() as editor:
            editor.delete_model(Item)
            editor.delete_model(Category)

    def setUp(self):
        Item.objects.all().delete()
        Category.objects.all().delete()
        self.category = Category.objects.create(name='分类', status='active')

    def create_item(self, **kwargs):
        return Item.objects.create(name='样品', code='sample', category=self.category, **kwargs)

    def test_fields_round_trip_and_checks(self):
        item = self.create_item(metadata={'enabled': True}, compact={'a': 1},
                                pairs={'key': 'value'}, words=['a', 'b'], composite={'size': 's'})
        item.refresh_from_db()
        self.assertEqual(item.words, ['a', 'b'])
        self.assertEqual(item.composite, {'size': 's'})
        self.assertEqual(item.metadata, {'enabled': True})
        self.assertEqual(item.compact, {'a': 1})
        self.assertEqual(item.pairs, {'key': 'value'})
        self.assertIsNotNone(item.create_time)
        self.assertIsNotNone(item.modify_time)
        self.assertEqual(Item.check(), [])

    @unittest.skipUnless(connection.features.supports_json_field, 'requires JSON support')
    def test_auto_json_native(self):
        field = Item._meta.get_field('payload')
        native = models.JSONField()
        native.set_attributes_from_name('payload')
        self.assertEqual(field.db_parameters(connection), native.db_parameters(connection))
        item = self.create_item(payload={'owner': self.category, 'nested': {'n': 3}})
        item.refresh_from_db()
        self.assertEqual(item.payload['owner'], self.category.pk)
        self.assertEqual(Item.objects.get(payload__nested__n=3).pk, item.pk)
        self.assertEqual(Item.objects.values_list('payload__nested__n', flat=True).get(), 3)
        self.assertIsInstance(field.clone(), utils.AutoJSONField)
        self.assertIs(field.clone().encoder, utils.JSONEncoder)
        self.assertEqual(type(field.formfield()), type(Item._meta.get_field('metadata').formfield()))

    def test_auto_json_text_fallback(self):
        field = Item._meta.get_field('payload')
        with patch.object(connection.features, 'supports_json_field', False):
            self.assertEqual(field.db_type(connection), models.TextField().db_type(connection))
            self.assertIsNone(field.db_check(connection))
            self.assertEqual(field.check(databases=['default']), [])
            for value in [{'a': [1, False]}, 'text', None]:
                item = self.create_item(payload=value)
                item.refresh_from_db()
                self.assertEqual(item.payload, value)
                item.delete()

    def test_field_migration_round_trip(self):
        field = Item._meta.get_field('composite')
        _, _, args, kwargs = field.deconstruct()
        rebuilt = utils.CompositeChoicesField(*args, **kwargs)
        self.assertEqual(rebuilt.choice_set, field.choice_set)
        self.assertEqual(rebuilt.format_str, field.format_str)

    def test_model_form_render_and_clean(self):
        form_class = modelform_factory(Item, fields=['metadata', 'pairs', 'words', 'composite', 'numbers'])
        form = form_class(data={
            'metadata': '{"a": 1}', 'pairs': 'key:value', 'words': 'a,b',
            'composite_0': 's', 'numbers': ['1', '2'],
        })
        self.assertTrue(form.is_valid(), form.errors)
        self.assertEqual(form.cleaned_data['numbers'], ['1', '2'])
        self.assertIn('textarea', form.as_p())
        form.instance.name = '表单'
        form.instance.code = 'form'
        form.instance.category = self.category
        item = form.save()
        item.refresh_from_db()
        self.assertEqual(item.numbers, '1,2')
        self.assertEqual(item.words, ['a', 'b'])
        item.full_clean()
        from xyz_util.formutils import form2dict
        self.assertIn('words', form2dict(form))

    def test_number_validation(self):
        field = Item._meta.get_field('numbers')
        self.assertEqual(field.clean([1, 2], None), '1,2')
        with self.assertRaises(ValidationError):
            field.clean(['3'], None)

    def test_serialization_and_distinct(self):
        self.create_item()
        Item.objects.create(name='另一个', code='another', category=self.category)
        self.assertEqual(list(utils.distinct(Item.objects.all(), 'category_id')), [self.category.pk])
        self.assertEqual(json.loads(json.dumps(Item.objects.order_by('pk').values('name'), cls=utils.JSONEncoder)),
                         [{'name': '样品'}, {'name': '另一个'}])
        self.assertEqual(utils.count_by(Item.objects.all(), 'category_id'), [(self.category.pk, 2)])
        self.assertEqual(utils.multi_group_by(Item.objects.all(), 'category_id, code')[0]['C'], 1)

    def test_related_choices_display(self):
        item = self.create_item()
        data = utils.object2dict4display(item, ['category.status'])
        self.assertEqual(data['category.status']['value'], '启用')
        with self.assertRaises(FieldDoesNotExist):
            utils.get_related_fields(Item, 'missing')

    def test_correlation_escapes_literals_and_joins(self):
        item = self.create_item()
        Item.objects.filter(pk=item.pk).update(name="a%'_")
        row = Item.objects.annotate(score=utils.CharCorrelation([models.F('name'), "a%'_a"])).get()
        self.assertEqual(row.score, 4)
        row = Item.objects.annotate(score=utils.CharCorrelation([models.F('category__name'), '分类'])).get()
        self.assertEqual(row.score, 2)
        row = Item.objects.annotate(score=utils.CharCorrelation([models.F('name'), ''])).get()
        self.assertEqual(row.score, 0)

    def test_code_update_fields(self):
        item = self.create_item()
        item.code = ''
        with patch.object(utils, 'auto_code', return_value='generated'):
            item.save(update_fields=['name'])
        item.refresh_from_db()
        self.assertEqual(item.code, 'generated')
        item.code = ''
        with patch.object(utils, 'auto_code') as generate:
            item.save(update_fields=[])
        generate.assert_not_called()

    def test_transfer_unique_constraints_and_connection_guard(self):
        transfer = utils.BaseTransfer('legacy', conn_config={'NAME': ':memory:'})
        self.assertEqual(tuple(transfer.get_unique_keys(Item)), ('name', 'category'))
        with self.assertRaises(ValueError):
            utils.BaseTransfer('default')

    def test_topological_sort(self):
        self.assertEqual(utils.topological_sort({'category': {'item'}, 'item': set()}), ['category', 'item'])
        with self.assertRaises(Exception):
            utils.topological_sort({'a': {'b'}, 'b': {'a'}})
