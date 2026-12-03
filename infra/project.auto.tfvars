# Team 5 project settings for the instructor's Terraform scaffold (R1).
# Copy to ~/terraform-scaffold/project.auto.tfvars. Started from presets/option1-cityflow.auto.tfvars;
# we added "mapreduce" so the MapReduce job also runs from our own OCIR image (R2).
# Identity (terraform.tfvars) and state (terraform.tfstate) are never committed; the state is backed up
# to bucket 4218-team5-tfstate after every apply.
image_repos = ["replayer", "processor", "api", "loadgen", "mapreduce"]
topics      = { trips = 6 }      # key = pickup zone; 6 partitions -> up to 6 processor pods
