# Repository for Social Housing dags

## Documentation for Lakehouse engine


### Refresh of Empire / Zig Operations metadata

If Zig has a new release we can discover new metadata by refreshing locally. Than commit to the Git repo and it will be available for the next data sync.

```bash
python refresh_empire_metadata.py
git diff dags/metadata/
git add dags/metadata/
git commit -m "Refresh Empire API metadata"
git push
```

