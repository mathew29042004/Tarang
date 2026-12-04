# TARANG full-scale environment on AWS: VPC, EKS, an S3 lake bucket and an IAM role
# the Flink pods assume through IRSA (no static keys). Kafka runs on EKS via Strimzi
# (same manifests as locally); swap in MSK by adding an aws_msk_cluster if preferred.
#
#   terraform init && terraform apply      # ~15 min
#   ... run bench/throughput.py against it ...
#   terraform destroy                      # everything, including the bucket (force_destroy)

terraform {
  required_version = ">= 1.6"
  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = ">= 5.40"
    }
  }
}

provider "aws" {
  region = var.region
  default_tags {
    tags = { project = "tarang", owner = var.owner, ttl = "delete-after-benchmark" }
  }
}

data "aws_availability_zones" "available" {
  state = "available"
}

locals {
  name = "tarang-${var.env}"
  azs  = slice(data.aws_availability_zones.available.names, 0, 3)
}

module "vpc" {
  source  = "terraform-aws-modules/vpc/aws"
  version = "~> 5.8"

  name            = local.name
  cidr            = "10.40.0.0/16"
  azs             = local.azs
  private_subnets = ["10.40.0.0/19", "10.40.32.0/19", "10.40.64.0/19"]
  public_subnets  = ["10.40.96.0/22", "10.40.100.0/22", "10.40.104.0/22"]

  enable_nat_gateway = true
  single_nat_gateway = true # benchmark environment: one NAT keeps cost down

  private_subnet_tags = { "kubernetes.io/role/internal-elb" = 1 }
  public_subnet_tags  = { "kubernetes.io/role/elb" = 1 }
}

module "eks" {
  source  = "terraform-aws-modules/eks/aws"
  version = "~> 20.24"

  cluster_name                             = local.name
  cluster_version                          = var.kubernetes_version
  vpc_id                                   = module.vpc.vpc_id
  subnet_ids                               = module.vpc.private_subnets
  cluster_endpoint_public_access           = true
  enable_cluster_creator_admin_permissions = true
  enable_irsa                              = true

  cluster_addons = {
    coredns                = {}
    kube-proxy             = {}
    vpc-cni                = {}
    aws-ebs-csi-driver     = { service_account_role_arn = module.ebs_csi_irsa.iam_role_arn }
    eks-pod-identity-agent = {}
  }

  eks_managed_node_groups = {
    # Kafka brokers and ClickHouse: memory and EBS throughput.
    data = {
      instance_types = [var.data_instance_type]
      min_size       = 3
      max_size       = 3
      desired_size   = 3
      labels         = { role = "data" }
    }
    # Flink TaskManagers, bridge, simulator: CPU. Spot is fine; Flink recovers from checkpoints.
    compute = {
      instance_types = var.compute_instance_types
      capacity_type  = "SPOT"
      min_size       = 2
      max_size       = 8
      desired_size   = var.compute_nodes
      labels         = { role = "compute" }
    }
  }
}

module "ebs_csi_irsa" {
  source  = "terraform-aws-modules/iam/aws//modules/iam-role-for-service-accounts-eks"
  version = "~> 5.44"

  role_name             = "${local.name}-ebs-csi"
  attach_ebs_csi_policy = true
  oidc_providers = {
    main = {
      provider_arn               = module.eks.oidc_provider_arn
      namespace_service_accounts = ["kube-system:ebs-csi-controller-sa"]
    }
  }
}

# ---------------------------------------------------------------- lake bucket

resource "aws_s3_bucket" "lake" {
  bucket        = "${local.name}-lake-${data.aws_caller_identity.me.account_id}"
  force_destroy = true
}

data "aws_caller_identity" "me" {}

resource "aws_s3_bucket_public_access_block" "lake" {
  bucket                  = aws_s3_bucket.lake.id
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

resource "aws_s3_bucket_server_side_encryption_configuration" "lake" {
  bucket = aws_s3_bucket.lake.id
  rule {
    apply_server_side_encryption_by_default { sse_algorithm = "AES256" }
  }
}

resource "aws_s3_bucket_lifecycle_configuration" "lake" {
  bucket = aws_s3_bucket.lake.id
  rule {
    id     = "expire-old-checkpoints"
    status = "Enabled"
    filter { prefix = "checkpoints/" }
    expiration { days = 7 }
  }
}

# ---------------------------------------------------------------- Flink role (IRSA)

data "aws_iam_policy_document" "flink_s3" {
  statement {
    actions   = ["s3:ListBucket", "s3:GetBucketLocation"]
    resources = [aws_s3_bucket.lake.arn]
  }
  statement {
    actions   = ["s3:GetObject", "s3:PutObject", "s3:DeleteObject", "s3:AbortMultipartUpload"]
    resources = ["${aws_s3_bucket.lake.arn}/*"]
  }
}

resource "aws_iam_policy" "flink_s3" {
  name   = "${local.name}-flink-s3"
  policy = data.aws_iam_policy_document.flink_s3.json
}

module "flink_irsa" {
  source  = "terraform-aws-modules/iam/aws//modules/iam-role-for-service-accounts-eks"
  version = "~> 5.44"

  role_name        = "${local.name}-flink"
  role_policy_arns = { s3 = aws_iam_policy.flink_s3.arn }
  oidc_providers = {
    main = {
      provider_arn               = module.eks.oidc_provider_arn
      namespace_service_accounts = ["tarang:flink"]
    }
  }
}
