from discord_db.servers import database_server


def test_the_server_logs_through_the_main_logger():
    '''Only the 'main' logger has the OTLP handler, so a module-named logger ships nothing to Loki, and
    'database tier failed serving ...' is the line that says a store call failed.'''
    assert database_server.logger.name == 'main'
