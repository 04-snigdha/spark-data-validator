import great_expectations as gx

class SparkValidator:
    def __init__(self, df, suite_name="data_quality_suite"):
        # 1. Get the Context
        self.context = gx.get_context()
        self.df = df
        self.suite_name = suite_name
        
        # 2. Setup the Datasource, Asset, and Batch Definition (GX 1.0 Syntax)
        datasource = self.context.data_sources.add_or_update_spark(
            name="spark_datasource", 
            persist=False
        )
        self.data_asset = datasource.add_dataframe_asset(name="transactions_asset")
        # In 1.0, we explicitly define how the batch is gathered
        self.batch_definition = self.data_asset.add_batch_definition_whole_dataframe("whole_dataframe")
        
        # 3. Create or update Expectation Suite
        self.suite = self.context.suites.add_or_update(gx.ExpectationSuite(name=self.suite_name))

    def run_validation(self):
        """Define and run expectations using GX 1.0 Checkpoints"""
        
        # 4. Define Data Quality Rules directly on the Suite (No more Validator!)
        self.suite.add_expectation(gx.expectations.ExpectColumnValuesToNotBeNull(column="transaction_id"))
        self.suite.add_expectation(gx.expectations.ExpectColumnValuesToBeBetween(column="amount", min_value=0, max_value=10000))
        self.suite.add_expectation(gx.expectations.ExpectColumnValuesToBeInSet(column="status", value_set=["PAID", "PENDING", "FAILED"]))

        # 5. Create a Validation Definition (Links data to the rules)
        validation_def = gx.ValidationDefinition(
            name="transactions_validation",
            data=self.batch_definition,
            suite=self.suite
        )
        self.context.validation_definitions.add_or_update(validation_def)

        # 6. Build and Run the Checkpoint
        checkpoint = gx.Checkpoint(
            name="transactions_checkpoint",
            validation_definitions=[validation_def],
            # Explicitly tell the checkpoint to update the HTML Data Docs
            actions=[gx.checkpoint.actions.UpdateDataDocsAction(name="update_docs")] 
        )
        self.context.checkpoints.add_or_update(checkpoint)
        
        # Pass the runtime dataframe via batch_parameters
        checkpoint_result = checkpoint.run(batch_parameters={"dataframe": self.df})

        # Return the success flag
        return {"success": checkpoint_result.success}