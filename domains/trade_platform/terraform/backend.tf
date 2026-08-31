# Local backend: acceptable for this case study's single-operator trial
# scope. *.tfstate is gitignored. A team deployment would swap this for
# a remote backend (e.g. an S3/GCS bucket or Terraform Cloud) — not needed
# here and not built, since this case study doesn't call for multi-operator
# state.
terraform {
  backend "local" {
    path = "terraform.tfstate"
  }
}
