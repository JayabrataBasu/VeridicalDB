"""Models for django_orm.py."""
from django.db import models
from django.contrib.auth.models import User

class Book(models.Model):
    title = models.CharField(max_length=50)
    price = models.FloatField(default=0)
    owner = models.ForeignKey(User, on_delete=models.CASCADE)
    at = models.DateTimeField(auto_now_add=True)
    day = models.DateField(null=True)
    data = models.JSONField(null=True)
    ok = models.BooleanField(default=True)

    class Meta:
        app_label = 'shop'

class Tag(models.Model):
    name = models.CharField(max_length=10, unique=True)
    books = models.ManyToManyField(Book)

    class Meta:
        app_label = 'shop'
