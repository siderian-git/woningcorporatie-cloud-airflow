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

Testing of Empire configuration:

List companies:

```bash
python test_empire.py --list-companies
```

First portforward Trino to port 8083 on your localhost:

```bash
kubectl port-forward \
    -n trino \
    svc/trino \
    8083:8080
```


Dryrun:

```bash
python test_empire_configuration.py \
    --companies-only
```

Now add the companies to the Lakehouse Empire configuration:

```bash
python test_empire_configuration.py \
    --companies-only \
    --apply
```

Add all endpoint configurations for one company:

```bash
python test_empire_configuration.py \
    --company-id f4d68953-ac05-f011-bc15-8a7dafd7089f \
    --apply
```

Or all companies and all endpoint configurations:

```bash
python test_empire_configuration.py --apply
```