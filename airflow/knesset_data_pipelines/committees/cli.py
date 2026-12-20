import click


@click.group()
def committees():
    pass


@committees.command()
def parsed_document_committee_sessions(**kwargs):
    from .parsed_document_committee_sessions import main
    main(**kwargs)


@committees.command('render-site')
@click.option('--committee-id', type=int, help='render one committee, for example 4193')
@click.option('--skip-upload', is_flag=True, help='write HTML locally and do not upload to Cloud Storage')
@click.option('--skip-meetings', is_flag=True, help='render committee pages only')
def render_site(**kwargs):
    """Render committee and meeting pages from Postgres and publish them."""
    from .dist_site import main
    main(**kwargs)
