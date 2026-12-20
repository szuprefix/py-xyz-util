import unittest
from contextlib import closing, contextmanager
from unittest.mock import patch

from sqlalchemy import Column, Integer, String, event
from sqlalchemy.orm import declarative_base

from xyz_util.sqlalchemyutils import DatabaseManager, ModelManager, ModelOperations


Base = declarative_base()


class User(Base):
    __tablename__ = 'iterator_users'
    id = Column(Integer, primary_key=True)
    name = Column(String)


class IteratorTests(unittest.TestCase):
    def setUp(self):
        self.db = DatabaseManager('sqlite:///:memory:', binds={'archive': 'sqlite:///:memory:'})
        self.addCleanup(self.db.close)
        for engine in (self.db.engine, self.db.get_engine('archive')):
            Base.metadata.create_all(engine)
            with engine.begin() as connection:
                connection.execute(User.__table__.insert(), [
                    {'id': i, 'name': f'user{i}'} for i in range(1, 26)
                ])
        self.operations = ModelOperations(self.db)
        self.manager = ModelManager(self.operations, User)
        self.table = self.db.reflect_table(User.__tablename__)

    def test_iteration_matches_all_with_filters_and_slicing(self):
        for manager in (self.manager, self.table.objects):
            qs = manager.filter(id__gt=4).exclude(id=7).order_by('-id')[2:11]
            expected = qs.all()
            self.assertEqual(list(qs.iterator(3)), expected)
            with patch.object(qs, 'all', side_effect=AssertionError('iteration must not call all')):
                self.assertEqual(list(qs), expected)
            self.assertEqual(list(manager.filter(id=999).iterator(2)), [])

    def test_lazy_execution_and_bounded_orm_loading(self):
        loaded, statements = [], []
        def on_load(instance, context):
            loaded.append(instance.id)
        def on_execute(*args):
            statements.append(True)
        event.listen(User, 'load', on_load)
        event.listen(self.db.engine, 'before_cursor_execute', on_execute)
        self.addCleanup(event.remove, User, 'load', on_load)
        self.addCleanup(event.remove, self.db.engine, 'before_cursor_execute', on_execute)
        with closing(self.manager.order_by('id').iterator(4)) as rows:
            self.assertEqual(statements, [])
            self.assertEqual(next(rows)['id'], 1)
            self.assertEqual(len(statements), 1)
            self.assertLessEqual(len(loaded), 4)
            self.assertEqual(len(list(rows)), 24)
            self.assertEqual(len(statements), 1)

    def track_resources(self):
        original = self.db.get_session
        resources = {}
        @contextmanager
        def tracked(bind_key=None):
            with original(bind_key) as session:
                resources['session'] = session
                execute = session.execute
                def record(*args, **kwargs):
                    result = execute(*args, **kwargs)
                    resources['result'] = result
                    return result
                with patch.object(session, 'execute', side_effect=record):
                    try:
                        yield session
                    finally:
                        resources['exited'] = True
        return resources, patch.object(self.db, 'get_session', tracked)

    def test_resources_closed_on_exhaustion_and_early_close(self):
        for manager in (self.manager, self.table.objects):
            for early in (True, False):
                resources, tracking = self.track_resources()
                with tracking:
                    rows = manager.iterator(3)
                    next(rows)
                    if early:
                        rows.close()
                    else:
                        list(rows)
                self.assertTrue(resources['exited'])
                self.assertTrue(resources['result'].closed)
                self.assertFalse(resources['session'].in_transaction())

    def test_serialization_failure_closes_resources(self):
        resources, tracking = self.track_resources()
        qs = self.manager.get_queryset()
        with tracking, patch.object(qs, '_serialize', side_effect=RuntimeError('serialize')):
            with self.assertRaisesRegex(RuntimeError, 'serialize'):
                next(qs.iterator(3))
        self.assertTrue(resources['result'].closed)
        self.assertFalse(resources['session'].in_transaction())

    def test_named_binding(self):
        self.db.execute('DELETE FROM iterator_users')
        for manager in (self.manager, self.table.objects):
            self.assertEqual(len(list(manager.using('archive').iterator(4))), 25)
            self.assertEqual(list(manager.iterator(4)), [])

    def test_invalid_chunk_size(self):
        for value in (0, -1, True, False, 1.5, '10', None):
            with self.subTest(value=value), self.assertRaises(ValueError):
                self.manager.iterator(value)
