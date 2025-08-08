from airflow.hooks.postgres_hook import PostgresHook
from airflow.models import BaseOperator
from airflow.utils.decorators import apply_defaults
from airflow.secrets.metastore import MetastoreBackend

class StageToRedshiftOperator(BaseOperator):
    template_fields = ("s3_key",)
    copy = """
        COPY {}
        FROM '{}'
        ACCESS_KEY_ID '{}'
        SECRET_ACCESS_KEY '{}'
        FORMAT AS JSON '{}';
    """


    @apply_defaults
    def __init__(self,
                 redshift_conn_id="",
                 aws_credentials_id="",
                 table="",
                 s3_bucket="",
                 s3_key="",
                 json_paths="",
                 *args, **kwargs):

        super(StageToRedshiftOperator, self).__init__(*args, **kwargs)
        self.table = table
        self.redshift_conn_id = redshift_conn_id
        self.s3_bucket = s3_bucket
        self.s3_key = s3_key
        self.json_paths = json_paths
        self.aws_credentials_id = aws_credentials_id

    def execute(self, context):
        metastoreBackend = MetastoreBackend()
        aws_connection=metastoreBackend.get_connection(self.aws_credentials_id)
        redshift = PostgresHook(postgres_conn_id=self.redshift_conn_id)

        self.log.info("Clearing data from destination Redshift table")
        redshift.run("DELETE FROM {}".format(self.table))

        self.log.info("Copying data from S3 to Redshift")
        rendered_key = self.s3_key.format(**context)
        s3_path = "s3://{}/{}".format(self.s3_bucket, rendered_key)

        if self.json_paths == "":
            formatted_sql = StageToRedshiftOperator.copy.format(
                self.table,
                s3_path,
                aws_connection.login,
                aws_connection.password,
                "auto"
            )
            self.log.debug(f"Running query: {formatted_sql}")
        else:
            self.json_paths = "s3://{}/{}".format(self.s3_bucket, self.json_paths)
            formatted_sql = StageToRedshiftOperator.copy.format(
                self.table,
                s3_path,
                aws_connection.login,
                aws_connection.password,
                self.json_paths
            )
            self.log.debug(f"Running query: {formatted_sql}")
        redshift.run(formatted_sql)




