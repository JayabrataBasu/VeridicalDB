"""Uses a server through Django: django_orm.py PORT."""
import sys, traceback, datetime, os
from django.conf import settings
settings.configure(DEBUG=True, USE_TZ=True, TIME_ZONE='UTC', SECRET_KEY='x', DEFAULT_AUTO_FIELD='django.db.models.BigAutoField', INSTALLED_APPS=['django.contrib.contenttypes', 'django.contrib.auth', 'django.contrib.sessions', 'django.contrib.admin', 'django.contrib.messages', 'shop'], DATABASES={'default': {'ENGINE': 'django.db.backends.postgresql', 'NAME': 'db_django', 'USER': 'admin', 'PASSWORD': 'adminpw', 'HOST': '127.0.0.1', 'PORT': sys.argv[1]}})
import django
django.setup()
from django.core.management import call_command
from django.db import models, connection, transaction, IntegrityError
from django.db.models import Count, Sum, F, Q, Avg
from django.contrib.auth.models import User, Group
failed = 0

def t(name, f):
    global failed
    try:
        f()
    except Exception as e:
        failed += 1
        print('  django:', name, type(e).__name__, str(e)[:300].replace('\n', ' '))
        q = connection.queries[-1:] if connection.queries else ''
        print('     last:', str(q)[:500])
        try:
            connection.rollback()
        except Exception:
            pass
t('migrate', lambda: call_command('migrate', verbosity=0))
from shop.models import Book, Tag

def mk():
    with connection.schema_editor() as ed:
        ed.create_model(Book)
        ed.create_model(Tag)
t('schema editor', mk)

def f():
    u = User.objects.create_user('ann', 'a@b.c', 'pw')
    assert u.pk
    User.objects.create_superuser('root', 'r@b.c', 'pw')
    b = Book.objects.create(title='A', price=2.5, owner=u, data={'k': [1, 2]}, day=datetime.date(2026, 1, 2))
    b.refresh_from_db()
    assert b.data == {'k': [1, 2]} and b.at.tzinfo, b.data
    Book.objects.bulk_create([Book(title=str(i), price=i, owner=u) for i in range(20)])
    g = Tag.objects.create(name='t')
    g.books.add(b)
    assert list(b.tag_set.all()) == [g]
t('create', f)

def f():
    assert Book.objects.filter(owner__username='ann', price__gte=5).count() == 15
    assert Book.objects.filter(title__icontains='a').exists()
    assert Book.objects.aggregate(s=Sum('price'), a=Avg('price'))['s'] == 192.5
    r = list(User.objects.annotate(n=Count('book')).order_by('-n').values_list('username', 'n'))
    assert r == [('ann', 21), ('root', 0)], r
    Book.objects.filter(title='A').update(price=F('price') * 2)
    assert Book.objects.get(title='A').price == 5
    assert len(Book.objects.select_related('owner').prefetch_related('tag_set')[3:8]) == 5
    assert Book.objects.filter(Q(title='A') | Q(price__lt=2), at__year=datetime.datetime.now(datetime.timezone.utc).year).count() == 3
    assert Book.objects.filter(at__date=datetime.datetime.now(datetime.timezone.utc).date()).count() == 21
t('query', f)

def f():
    o, c = Tag.objects.get_or_create(name='q')
    assert c
    o, c = Tag.objects.update_or_create(name='q', defaults={'name': 'q2'})
    assert not c
    Tag.objects.bulk_create([Tag(name='q2'), Tag(name='q3')], ignore_conflicts=True)
t('get_or_create', f)

def f():
    try:
        with transaction.atomic():
            Tag.objects.create(name='dup')
            Tag.objects.create(name='dup')
        assert 0
    except IntegrityError:
        pass
    assert not Tag.objects.filter(name='dup').exists()
    with transaction.atomic():
        Tag.objects.create(name='outer')
        try:
            with transaction.atomic():
                Tag.objects.create(name='outer')
        except IntegrityError:
            pass
    assert Tag.objects.filter(name='outer').exists()
    with transaction.atomic():
        assert Book.objects.select_for_update().get(title='A')
t('transactions', f)
t('json lookup', lambda: Book.objects.get(data__k=[1, 2]))
t('dates', lambda: list(Book.objects.dates('at', 'month')))
t('delete cascade', lambda: User.objects.get(username='ann').delete())

def f():
    from io import StringIO
    o = StringIO()
    call_command('inspectdb', stdout=o)
    assert 'class AuthUser' in o.getvalue() and 'ForeignKey' in o.getvalue(), o.getvalue()[:300]
    assert 'rror' not in o.getvalue(), [l for l in o.getvalue().split('\n') if 'rror' in l or 'Unable' in l][:3]
t('inspectdb', f)

def f():
    from django.test import Client
    settings.ROOT_URLCONF = 'shop.urls'
    settings.ALLOWED_HOSTS = ['*']
    settings.MIDDLEWARE = ['django.contrib.sessions.middleware.SessionMiddleware', 'django.contrib.auth.middleware.AuthenticationMiddleware', 'django.contrib.messages.middleware.MessageMiddleware']
    settings.TEMPLATES = [{'BACKEND': 'django.template.backends.django.DjangoTemplates', 'APP_DIRS': True, 'OPTIONS': {'context_processors': ['django.template.context_processors.request', 'django.contrib.auth.context_processors.auth', 'django.contrib.messages.context_processors.messages']}}]
    c = Client()
    assert c.login(username='root', password='pw')
    r = c.get('/admin/auth/user/')
    assert r.status_code == 200 and b'root' in r.content, r.status_code
t('admin site', f)

def f():
    with connection.schema_editor() as ed:
        n = models.IntegerField(default=7)
        n.set_attributes_from_name('n')
        n.model = Book
        ed.add_field(Book, n)
        old = Book._meta.get_field('title')
        new = models.CharField(max_length=80, db_index=True)
        new.set_attributes_from_name('title')
        new.model = Book
        ed.alter_field(Book, old, new)
        ed.remove_field(Book, n)
        ed.delete_model(Tag)
t('alter', f)
print('django:', failed, 'failed')
sys.exit(failed > 0)
